export * as SessionAcpTurn from "./turn.js"

import type { Client, CreateElicitationRequest, CreateElicitationResponse, SessionUpdate } from "@agentclientprotocol/sdk"
import { waitForAbort } from "@opencode/util/process"
import { Agent } from "../../agent.js"
import { Config } from "../../config.js"
import { Form } from "../../form.js"
import { Money } from "@opencode/schema/money"
import { Model } from "@opencode/schema/model"
import { Provider } from "@opencode/schema/provider"
import { Tool, normalizeImages } from "../../tool.js"
import { Image } from "../../image.js"
import { Cause, Clock, DateTime, Effect, Exit, Fiber, Option, Schema, Stream } from "effect"
import { createHash } from "node:crypto"
import { TextBoundary } from "@opencode/util/text-boundary"
import { Bus } from "../../bus.js"
import { Credential } from "../../credential.js"
import { Database } from "../../database/database.js"
import { Snapshot } from "../../snapshot.js"
import { buildPrompt } from "../compaction.js"
import { SessionCompactionSubagents } from "../compaction-subagents.js"
import { SessionCompactionBackground } from "../compaction-background.js"
import { SessionEvent } from "../event.js"
import { StepFailedError } from "../error.js"
import { SessionMessage } from "../message.js"
import { contentFilterError } from "../to-session-error.js"
import { SessionTitle } from "../title.js"
import { createStreamEventPublisher } from "../runner/publish-stream-event.js"
import type { RelativePath } from "../../schema.js"
import type { SessionSchema } from "../schema.js"
import { KV } from "../../kv.js"
import { Flag } from "../../flag.js"
import { Job } from "../../job.js"
import { SessionStore } from "../store.js"
import { SubagentDepth } from "../subagent-depth.js"
import type { AcpBackend, Peer } from "./backend.js"
import { orderedWrites } from "./writes.js"
import {
  clearAdvertisedCommands,
  normalizeAdvertisedCommands,
  setAdvertisedCommands,
} from "./commands.js"
import type { AdvertisedCommand } from "../../command.js"
import { canonicalPath } from "#acp-connection"
import {
  checkpoint,
  content,
  CONTEXT_INSTRUCTIONS_REMOVED,
  fingerprint,
  PROJECT_INSTRUCTIONS_REMOVED,
  resumeCheckpoint,
  runtimeInstructions,
  transcript,
} from "./history.js"
import { PluginHooks } from "../../plugin/hooks.js"
import { SessionHookMessage } from "../hook-message.js"
import { toLLMMessages } from "../runner/to-llm-message.js"
import {
  backendOf,
  Checkpoint,
  clearDispatchingSteer,
  clearPendingSteer,
  ExternalBinding,
  ExternalContextState,
  ExternalMetadata,
  externalBindingKey,
  externalContextKey,
  externalTargetKey,
  loadSteerHandoff,
  Mapping,
  mappingKey,
  markDispatchingSteer,
  pendingKey,
  restorePendingSteer,
  resumeKey,
  ResumeCheckpoint,
  revertHandledKey,
  revertKey,
  type AcpFileRange,
  type RetryBoundary,
  retryBoundaryKey,
  unsentSteerKey,
} from "./mapping.js"
import {
  bridgeResultMetadata,
  cancelled,
  formatPermissionDenialSummary,
  output,
  type AskDecision,
} from "./output.js"
import { SessionAcpPermission } from "./permission.js"
import { SessionAcpElicitation } from "./elicitation.js"
import { Location } from "../../location.js"
import { LocationServiceMap } from "../../location-service-map.js"
import { Permission } from "../../permission.js"
import type { PermissionPolicy } from "../../permission/policy.js"
import { ToolOutput } from "../../tool-output.js"
import { AcpToolBridge } from "./bridge.js"
import { SubagentTool } from "../../tool/plugin/subagent.js"
import { McpInstructions } from "../../mcp/instructions.js"
import { generateTitle } from "./title.js"
import { workspaceMcpServerNames } from "./workspace-mcp.js"
import { detectQuotaBannerInText, detectQuotaInError, quotaErrorText } from "./quota.js"
import { recordAntigravityQuotaCooldown } from "../../plugin/provider/antigravity/usage.js"
import { SessionUsage } from "../usage.js"

export { generateTitle } from "./title.js"

type Input = {
  readonly backend: AcpBackend.Descriptor
  readonly cwd: string
  readonly sessionID: SessionSchema.ID
  readonly agent: Agent.ID
  readonly model: Model.Ref
  readonly modelID?: string
  readonly modelCost?: Model.Info["cost"]
  readonly effort?: string
  readonly account?: AcpBackend.Account
  readonly accountEpoch?: number
  readonly verifyAccount?: () => Effect.Effect<void, Error>
  readonly verifySession?: () => Effect.Effect<boolean>
  readonly prior: readonly SessionMessage.Info[]
  readonly current: readonly SessionMessage.Info[]
  readonly instructions?: string
  /** Explicit no-bridge instructions; an empty string means none, while undefined means the caller did not compute one. */
  readonly instructionsWithoutSkillBridge?: string
  readonly agentInstructions?: string
  readonly agentSystem?: string
  readonly toolPolicy?: PermissionPolicy.Policy
  readonly unavailable?: string
  readonly onContextLimit?: (size: number) => Effect.Effect<void>
  readonly retryAttempt?: number
  readonly startSnapshot?: Snapshot.ID
  readonly retryBoundary?: RetryBoundary
  /** Called once this retry attempt enters its protected finalizer and takes over revert-boundary settlement. */
  readonly onRetryTakeover?: () => void
  /** Asks whether a provider failure should be retried, for example after a plugin switched accounts. */
  readonly retryProviderFailure?: (
    attempt: number,
    error: {
      readonly type: string
      readonly message: string
      readonly retryAfterMs?: number
    },
  ) => Effect.Effect<{ readonly retry: boolean; readonly delay?: number; readonly configChanged?: boolean }>
  readonly interruption?: () => "user" | "shutdown" | undefined
  /** Consumes and returns the next eligible mid-turn steer batch when the session is still compatible. */
  readonly steer?: (
    getUsage: () => UsageSnapshot | undefined,
    canDispatch: () => boolean,
    onDelivered?: (id: SessionMessage.ID) => void,
  ) => Effect.Effect<readonly SessionMessage.Info[] | undefined>
  /** Re-checks session configuration and compaction occupancy before sending an already-promoted batch. */
  readonly revalidateSteer?: (getUsage: () => UsageSnapshot | undefined) => Effect.Effect<boolean>
  /** Synchronous occupancy ceiling check immediately before writing to the peer. */
  readonly steerUsageAllowed?: (usage: UsageSnapshot | undefined) => boolean
  /** Synchronous session-row config check immediately before writing to the peer. */
  readonly steerConfigAllowed?: () => boolean
  /** Atomically verifies committed session policy/state, transitions pending -> dispatching, and runs synchronous dispatch. */
  readonly withAccountLock?: <A, E>(effect: Effect.Effect<A, E>) => Effect.Effect<A, E>
  readonly commitSteerDispatch?: (
    steeredIDs: readonly SessionMessage.ID[],
    getUsage: () => UsageSnapshot | undefined,
    dispatchSync: () => "dispatched" | "retry" | "ineligible" | "aborted" | "settled-carry" | "settled-fail",
  ) => Effect.Effect<"dispatched" | "retry" | "ineligible" | "aborted" | "settled-carry" | "settled-fail">
  /** True when this turn is dispatching a previously carried unsent-steer batch stored in KV. */
  readonly carriedUnsent?: boolean
}

type CompactInput = {
  readonly backend: AcpBackend.Descriptor
  readonly cwd: string
  readonly sessionID: SessionSchema.ID
  readonly model: Model.Ref
  readonly modelID?: string
  readonly modelCost?: Model.Info["cost"]
  readonly effort?: string
  readonly account?: AcpBackend.Account
  readonly accountEpoch?: number
  readonly verifyAccount?: () => Effect.Effect<void, Error>
  readonly history: readonly SessionMessage.Info[]
  readonly reason: "manual" | "auto"
  readonly inputID?: SessionMessage.ID
  readonly unavailable?: string
  readonly agent?: Agent.ID
  readonly toolPolicy?: PermissionPolicy.Policy
  readonly launchContext?: AcpBackend.LaunchContext
}

type UsageSnapshot = { readonly used: number; readonly size: number }
type PromptResponse = Awaited<ReturnType<Peer["prompt"]>>
type PromptUsage = PromptResponse["usage"]
type CheckpointValue = NonNullable<ReturnType<typeof checkpoint>>["value"]
type NativeForkPlan = {
  readonly sourceSessionId: string
  readonly messageId?: string
  readonly fullTip: boolean
  readonly legacy?: boolean
  readonly offset: number
  readonly anchorID: SessionMessage.ID
  readonly prefix: string
  readonly reply: string
  readonly checkpoint: CheckpointValue
  readonly requireAgentMode: boolean
  readonly parentFork?: { readonly sessionID: SessionSchema.ID; readonly fingerprint: string }
}

const CANCEL_CONFIRM_MS = 1_000

async function waitForSettled(promises: readonly Promise<unknown>[], timeoutMs: number) {
  if (promises.length === 0) return true
  let timer: ReturnType<typeof setTimeout> | undefined
  try {
    const outcome = await Promise.race([
      Promise.allSettled(promises).then(() => "settled" as const),
      new Promise<"timeout">((resolve) => {
        timer = setTimeout(() => resolve("timeout"), timeoutMs)
        timer.unref?.()
      }),
    ])
    return outcome === "settled"
  } finally {
    clearTimeout(timer)
  }
}

function addUsage(a: PromptUsage, b: PromptUsage): PromptUsage {
  if (!a) return b
  if (!b) return a
  const sum = (x: number | null | undefined, y: number | null | undefined) =>
    x == null && y == null ? undefined : (x ?? 0) + (y ?? 0)
  return {
    totalTokens: a.totalTokens + b.totalTokens,
    inputTokens: a.inputTokens + b.inputTokens,
    outputTokens: a.outputTokens + b.outputTokens,
    cachedReadTokens: sum(a.cachedReadTokens, b.cachedReadTokens),
    cachedWriteTokens: sum(a.cachedWriteTokens, b.cachedWriteTokens),
    thoughtTokens: sum(a.thoughtTokens, b.thoughtTokens),
  }
}

function updateMessageId(update: SessionUpdate): string | undefined {
  if (update.sessionUpdate !== "agent_message_chunk" && update.sessionUpdate !== "agent_thought_chunk") return
  const candidate = "messageId" in update ? update.messageId : undefined
  return typeof candidate === "string" && candidate.length > 0 ? candidate : undefined
}

function contextTokens(usage: Awaited<ReturnType<Peer["prompt"]>>["usage"], snapshot: UsageSnapshot | undefined) {
  const output = Math.max(0, usage?.outputTokens ?? 0)
  const reasoning = Math.max(0, usage?.thoughtTokens ?? 0)
  const rawInput = Math.max(0, usage?.inputTokens ?? 0)
  const rawRead = Math.max(0, usage?.cachedReadTokens ?? 0)
  const rawWrite = Math.max(0, usage?.cachedWriteTokens ?? 0)
  const prompt = rawInput + rawRead + rawWrite
  if (!usage && snapshot) {
    return {
      input: Math.max(0, Math.floor(snapshot.used)),
      output: 0,
      reasoning: 0,
      cache: { read: 0, write: 0 },
    }
  }
  if (snapshot && Number.isFinite(snapshot.used) && snapshot.used >= 0 && prompt > 0) {
    // ACP PromptResponse.usage can sum tokens across every internal tool-loop step in a turn,
    // while usage_update.used reports the current context window occupancy.
    const target = Math.max(0, Math.floor(snapshot.used) - output)
    if (target < prompt) {
      const ratio = target / prompt
      const read = Math.round(rawRead * ratio)
      const write = Math.min(target - read, Math.round(rawWrite * ratio))
      return {
        input: Math.max(0, target - read - write),
        output,
        reasoning,
        cache: { read, write },
      }
    }
  }
  return {
    input: rawInput,
    output,
    reasoning,
    cache: { read: rawRead, write: rawWrite },
  }
}

function rawUsageTokens(usage: PromptUsage) {
  if (!usage) return undefined
  const count = (value: number | null | undefined) => {
    const numeric = value ?? 0
    return Number.isFinite(numeric) ? Math.max(0, numeric) : 0
  }
  return {
    input: count(usage.inputTokens),
    output: count(usage.outputTokens),
    reasoning: count(usage.thoughtTokens),
    cache: {
      read: count(usage.cachedReadTokens),
      write: count(usage.cachedWriteTokens),
    },
  }
}

// ACP PromptResponse.usage may sum several internal requests, so only the attributed usage_update occupancy is a
// reliable single-request context for context tiers. Without one, conservatively use the base catalog price.
function requestContextTokens(snapshot: UsageSnapshot | undefined) {
  if (!snapshot || !Number.isFinite(snapshot.used) || snapshot.used < 0) return undefined
  return Math.floor(snapshot.used)
}

// Price the provider's raw turn totals; occupancy-only snapshots have no raw usage and stay unpriced.
function usageCost(
  usage: PromptUsage,
  costs: Model.Info["cost"] | undefined,
  snapshot?: UsageSnapshot,
) {
  const tokens = rawUsageTokens(usage)
  if (!tokens || !costs?.length) return Money.USD.zero
  return SessionUsage.calculateCost(costs, tokens, requestContextTokens(snapshot), { missingContext: "base" })
}

type TitleInput = {
  readonly backend: AcpBackend.Descriptor
  readonly cwd: string
  readonly sessionID: SessionSchema.ID
  readonly modelID?: string
  readonly account?: AcpBackend.Account
  readonly text: string
}

const TITLE_MAX_LENGTH = 100
const SETUP_MS = 60_000
const IDLE_MS = 10 * 60_000
const COMPACT_MS = 15 * 60_000
class QuotaError extends Error {
  readonly retryAfterMs?: number
  constructor(message: string, retryAfterMs?: number) {
    super(message)
    this.retryAfterMs = retryAfterMs
  }
}
class AgentCancelledError extends Error {
  constructor() {
    super("The ACP agent cancelled the turn on its own.")
  }
}

const stopReasons = new Set(["end_turn", "max_tokens", "max_turn_requests", "refusal", "cancelled"])

const finishForStopReason = (stopReason: string): "stop" | "length" | "content-filter" => {
  if (stopReason === "max_tokens") return "length"
  if (stopReason === "refusal") return "content-filter"
  return "stop"
}

const stopReasonNotice = (stopReason: string) => {
  if (stopReason === "max_turn_requests")
    return "The ACP agent reached its per-turn request limit (max_turn_requests) before finishing. Send a follow-up message to continue."
  if (!stopReasons.has(stopReason))
    return `The ACP agent ended the turn with an unrecognized stop reason: ${JSON.stringify(stopReason)}.`
}

// Only a turn in progress produces these. Setup also sends config, command and mode updates,
// so those are not evidence that the agent has started the prompt.
const turnOutput = new Set(["agent_message_chunk", "agent_thought_chunk", "tool_call", "tool_call_update", "plan"])

function cancelOnAbort(peer: Peer, signal: AbortSignal) {
  const abort = () => void peer.cancel().catch(() => {})
  if (signal.aborted) abort()
  else signal.addEventListener("abort", abort, { once: true })
  return () => signal.removeEventListener("abort", abort)
}

// API callers can supply arbitrary Session and Message IDs. Keep the usual IDs readable
// without letting an unconstrained ID become a payload in the trace.
const traceID = (id: string) =>
  /^(?:ses|msg)_[a-f0-9]{12}[A-Za-z0-9]{14}$/.test(id) ? id : `sha256:${createHash("sha256").update(id).digest("hex")}`

export function managedAgentLaunchLog(input: {
  readonly sessionID: string
  readonly resumedExternal: boolean
  readonly launch: Record<string, unknown>
}) {
  if (input.resumedExternal) {
    return {
      message: "Antigravity ACP external session resumed with managed launch profile",
      fields: {
        sessionID: input.sessionID,
        requestedAgent: input.launch.agent,
        sessionAction: "resume",
        resumedExternal: true,
        originalSessionAgentRetained: true,
        isolationRetroactiveGuarantee: false,
        profileKind: input.launch.profileKind,
        systemPromptAppend: input.launch.systemPromptAppend,
        routingOffered: input.launch.routingOffered,
        toolNamesRequested: input.launch.toolNames,
      } satisfies Record<string, unknown>,
    }
  }
  return {
    message: "Antigravity ACP managed agent active",
    fields: { sessionID: input.sessionID, ...input.launch } satisfies Record<string, unknown>,
  }
}

const cancelElicitation = async (): Promise<CreateElicitationResponse> => ({ action: "cancel" })

const invalidSession = (error: unknown) =>
  error instanceof Error &&
  /session.*(?:not found|expired|invalid|unknown|closed|does not exist)|(?:unknown|invalid|no such) session|acp agent exited|connection closed/i.test(
    error.message,
  )

class TitleChanged extends Schema.TaggedError<TitleChanged>()("SessionAcpTurn.TitleChanged", {}) {}
class LateRefusalDuringEnd extends Schema.TaggedError<LateRefusalDuringEnd>()(
  "SessionAcpTurn.LateRefusalDuringEnd",
  {},
) {}

const activeExternalTargets = new Map<string, string>()

function acquireExternalTarget(binding: ExternalBinding, backendName: string, sessionID: string) {
  const key = externalTargetKey(
    binding.backendID,
    canonicalPath(binding.cwd),
    binding.sessionId,
    binding.accountKey,
    binding.workspaceID,
  )
  const holder = activeExternalTargets.get(key)
  if (holder !== undefined && holder !== sessionID) {
    throw new Error(
      `External ${backendName} session ${binding.sessionId} already has an active turn in OpenCode session ${holder}`,
    )
  }
  activeExternalTargets.set(key, sessionID)
  return () => {
    if (activeExternalTargets.get(key) === sessionID) activeExternalTargets.delete(key)
  }
}

export const make = Effect.gen(function* () {
  const bus = yield* Bus.Service
  const db = (yield* Database.Service).db
  const snapshots = yield* Snapshot.Service
  const authorize = yield* SessionAcpPermission.make
  const formsService = yield* Effect.serviceOption(Form.Service)
  const store = yield* SessionStore.Service
  const jobs = Option.getOrUndefined(yield* Effect.serviceOption(Job.Service))
  const kv = yield* KV.Service
  const toolRegistry = yield* Effect.serviceOption(Tool.Service)
  const image = yield* Effect.serviceOption(Image.Service)
  const agentRegistry = yield* Effect.serviceOption(Agent.Service)
  const configService = yield* Effect.serviceOption(Config.Service)
  const flagService = yield* Effect.serviceOption(Flag.Service)
  const mcpInstructionsService = yield* Effect.serviceOption(McpInstructions.Service)
  const pluginHooks = yield* Effect.serviceOption(PluginHooks.Service)
  const toolOutput = yield* Effect.serviceOption(ToolOutput.Service)
  const location = yield* Location.Service
  const self = LocationServiceMap.canonical(
    Location.Ref.make({ directory: location.directory, workspaceID: location.workspaceID }),
  )
  type SessionOwner = {
    targetKey: string
    cwd: string
    providerID: string
    peer: Peer
    client: Client
    bridge?: AcpToolBridge.Instance
    routingOffered: boolean
    launchKey?: string
    launch?: Record<string, unknown>
    commands: () => ReadonlySet<string> | undefined
    advertisedCommands: () => readonly AdvertisedCommand[] | undefined
    closed: boolean
    closing?: Promise<void>
    retiring?: boolean
    activeTurns: number
    retireAfterTurn?: boolean
    openedAtInvalidationSeq: number
    idle?: ReturnType<typeof setTimeout>
  }
  const sessions = new Map<SessionSchema.ID, SessionOwner>()
  const active = new Map<SessionSchema.ID, number>()
  const providerEpoch = new Map<string, number>()
  const accountEpoch = (providerID: string) => providerEpoch.get(providerID) ?? 0
  const pendingConnects = new Set<{ readonly providerID: string; readonly controller: AbortController }>()
  const handleAccountSwitch = (integrationID: string) => {
    providerEpoch.set(integrationID, accountEpoch(integrationID) + 1)
    for (const pending of [...pendingConnects]) {
      if (pending.providerID !== integrationID) continue
      pending.controller.abort(new Error(`Active ${integrationID} account changed`))
    }
  }
  let invalidationSeq = 0
  const invalidatedSessions = new Map<string, number>()
  const peerScopeKey = (
    backendID: string,
    cwd: string,
    peerSessionId: string,
    accountKey?: string,
    workspaceID?: string,
  ) => externalTargetKey(backendID, canonicalPath(cwd), peerSessionId, accountKey, workspaceID)
  // Ordinary sessions may resume the same ACP conversation after a directory move when account and
  // workspace are unchanged. External bindings remain strictly cwd-bound and reject such reuse.
  const acceptMigratedCheckpoint = <
    T extends {
      readonly value: { readonly cwd: string; readonly sessionId: string }
      readonly targetKey?: string
    },
  >(
    candidate: T | undefined,
    input: { readonly backend: AcpBackend.Descriptor; readonly cwd: string; readonly account?: AcpBackend.Account },
    workspaceID: string | undefined,
    allowCwdChange: boolean,
  ): T | undefined => {
    if (!candidate) return undefined
    if (canonicalPath(candidate.value.cwd) === canonicalPath(input.cwd)) return candidate
    if (!allowCwdChange) return undefined
    const expected = peerScopeKey(
      input.backend.id,
      candidate.value.cwd,
      candidate.value.sessionId,
      input.account?.key,
      workspaceID,
    )
    if (candidate.targetKey !== undefined) return candidate.targetKey === expected ? candidate : undefined
    return workspaceID === undefined ? candidate : undefined
  }
  const peerInvalidationSeq = (owner: Pick<SessionOwner, "targetKey">) =>
    invalidatedSessions.get(owner.targetKey) ?? 0
  const isOwnerInvalidated = (
    owner: Pick<SessionOwner, "retireAfterTurn" | "targetKey" | "openedAtInvalidationSeq">,
  ) => owner.retireAfterTurn === true || peerInvalidationSeq(owner) > owner.openedAtInvalidationSeq
  const invalidateSession = (targetKey: string) => {
    invalidationSeq += 1
    invalidatedSessions.delete(targetKey)
    invalidatedSessions.set(targetKey, invalidationSeq)
    if (invalidatedSessions.size > 512) {
      const oldest = invalidatedSessions.keys().next().value
      if (oldest !== undefined) invalidatedSessions.delete(oldest)
    }
  }
  const clearPeerInvalidation = (
    owner: Pick<SessionOwner, "targetKey" | "openedAtInvalidationSeq">,
  ) => {
    const recorded = invalidatedSessions.get(owner.targetKey)
    if (recorded !== undefined && recorded <= owner.openedAtInvalidationSeq) {
      invalidatedSessions.delete(owner.targetKey)
    }
  }
  const armIdle = (id: SessionSchema.ID, owner: SessionOwner, delay = IDLE_MS) => {
    clearTimeout(owner.idle)
    owner.idle = undefined
    owner.retiring = delay === 0
    if (owner.closed) return
    owner.idle = setTimeout(() => void remove(id, owner).catch(() => {}), delay).unref()
  }
  const acquireActive = (sessionID: SessionSchema.ID) => {
    active.set(sessionID, (active.get(sessionID) ?? 0) + 1)
    const owner = sessions.get(sessionID)
    if (owner) {
      clearTimeout(owner.idle)
      owner.idle = undefined
      owner.retiring = false
    }
  }
  const releaseActive = (sessionID: SessionSchema.ID) => {
    const remaining = (active.get(sessionID) ?? 1) - 1
    if (remaining > 0) {
      active.set(sessionID, remaining)
      return
    }
    active.delete(sessionID)
    const owner = sessions.get(sessionID)
    if (owner && !owner.closed && owner.idle === undefined) armIdle(sessionID, owner)
  }
  const withActive = <A, E, R>(sessionID: SessionSchema.ID, effect: Effect.Effect<A, E, R>) =>
    Effect.acquireUseRelease(
      Effect.sync(() => acquireActive(sessionID)),
      () => effect,
      () => Effect.sync(() => releaseActive(sessionID)),
    )
  let closing = false
  const remove = async (id: SessionSchema.ID, owner = sessions.get(id)) => {
    if (!owner) return
    owner.closed = true
    clearTimeout(owner.idle)
    owner.idle = undefined
    owner.closing ??= Promise.allSettled([owner.peer.close(), owner.bridge?.close()]).then(() => {
      if (sessions.get(id) === owner) {
        clearAdvertisedCommands(id)
        sessions.delete(id)
      }
    })
    await owner.closing
  }
  const resolveExternal = (options: {
    readonly sessionID: SessionSchema.ID
    readonly metadata: unknown
    readonly bindingRaw: unknown
    readonly targetOwner?: unknown
    readonly backend: AcpBackend.Descriptor
    readonly cwd: string
    readonly workspaceID?: string
    readonly account?: AcpBackend.Account
    readonly saved?: ReturnType<typeof checkpoint>
  }) => {
    const hasMetadata = options.metadata !== undefined
    const hasBinding = options.bindingRaw !== undefined
    if (!hasMetadata && !hasBinding) return undefined
    const binding = Schema.decodeUnknownOption(ExternalBinding)(options.bindingRaw)
    if (Option.isNone(binding)) {
      throw new Error("External ACP session binding is missing or corrupted; refusing to create a replacement session")
    }
    if (hasMetadata) {
      const metadata = Schema.decodeUnknownOption(ExternalMetadata)(options.metadata)
      if (Option.isNone(metadata)) {
        throw new Error("External ACP session metadata is corrupted; refusing to create a replacement session")
      }
      if (
        metadata.value.backendID !== binding.value.backendID ||
        metadata.value.sessionId !== binding.value.sessionId ||
        (metadata.value.cwd !== undefined && canonicalPath(metadata.value.cwd) !== canonicalPath(binding.value.cwd)) ||
        (metadata.value.workspaceID ?? undefined) !== (binding.value.workspaceID ?? undefined) ||
        (metadata.value.accountKey ?? undefined) !== (binding.value.accountKey ?? undefined)
      ) {
        throw new Error(
          "External ACP session metadata disagrees with persisted binding; refusing to create a replacement session",
        )
      }
    }
    if (binding.value.backendID !== options.backend.id) {
      throw new Error(
        `External session ${binding.value.sessionId} is bound to ACP backend ${binding.value.backendID}, not ${options.backend.id}`,
      )
    }
    if (canonicalPath(binding.value.cwd) !== canonicalPath(options.cwd)) {
      throw new Error(
        `External ${options.backend.name} session ${binding.value.sessionId} is bound to ${binding.value.cwd}, not ${options.cwd}`,
      )
    }
    if ((binding.value.workspaceID ?? undefined) !== (options.workspaceID ?? undefined)) {
      throw new Error(
        `External ${options.backend.name} session ${binding.value.sessionId} is bound to a different workspace`,
      )
    }
    if ((binding.value.accountKey ?? undefined) !== options.account?.key) {
      throw new Error(
        `Active ${options.backend.name} account changed since external session ${binding.value.sessionId} was attached`,
      )
    }
    if (options.saved && options.saved.value.sessionId !== binding.value.sessionId) {
      throw new Error(
        `Saved ACP checkpoint ${options.saved.value.sessionId} conflicts with bound external session ${binding.value.sessionId}`,
      )
    }
    if (options.targetOwner !== options.sessionID) {
      throw new Error(
        `External ${options.backend.name} session ${binding.value.sessionId} is no longer owned by this OpenCode session`,
      )
    }
    return binding.value
  }
  const parentForkState = Effect.fnUntraced(function* (
    parentID: SessionSchema.ID,
    backendID: string,
  ) {
    const parent = yield* store.get(parentID).pipe(Effect.orElseSucceed(() => undefined))
    if (!parent) return undefined
    const messages = transcript(
      yield* store.context(parentID, "local").pipe(Effect.orElseSucceed(() => [] as const)),
    )
    const mappingRaw = yield* kv.get(mappingKey(parentID, backendID))
    const recoveryRaw = yield* kv.get(resumeKey(parentID, backendID))
    const pendingRaw = yield* kv.get(pendingKey(parentID))
    const revertRaw = yield* kv.get(revertKey(parentID))
    const handledRaw = yield* kv.get(revertHandledKey(parentID, backendID))
    const busy = parent.time.busy === undefined ? undefined : DateTime.toEpochMillis(parent.time.busy)
    const idle = parent.time.idle === undefined ? undefined : DateTime.toEpochMillis(parent.time.idle)
    const activeCount = active.get(parentID) ?? 0
    return {
      parent,
      messages,
      mapping: Schema.decodeUnknownOption(Mapping)(mappingRaw),
      active: activeCount,
      running: busy !== undefined && (idle === undefined || busy > idle),
      fingerprint: fingerprint([
        DateTime.toEpochMillis(parent.time.updated),
        busy,
        idle,
        parent.revert,
        messages,
        mappingRaw,
        recoveryRaw,
        pendingRaw,
        revertRaw,
        handledRaw,
        activeCount,
      ]),
    }
  })
  const preparePeer = async (options: {
    workspaceID?: string
    sessionID: SessionSchema.ID
    backend: AcpBackend.Descriptor
    cwd: string
    modelID?: string
    effort?: string
    account?: AcpBackend.Account
    expectedEpoch: number
    verifyAccount?: () => Promise<void>
    saved: ReturnType<typeof checkpoint>
    external?: ExternalBinding
    signal: AbortSignal
    bridgeSelection?: AcpToolBridge.Selection
    matchBridge?: boolean
    agent?: Agent.ID
    toolPolicy?: PermissionPolicy.Policy
    launchContext?: AcpBackend.LaunchContext
    fork?: NativeForkPlan
    validateFork?: () => Promise<boolean>
  }) => {
    const {
      sessionID,
      backend,
      cwd,
      modelID,
      effort,
      account,
      expectedEpoch,
      verifyAccount,
      saved,
      external,
      signal,
      bridgeSelection,
      matchBridge,
      agent,
      toolPolicy,
      launchContext,
      fork,
      validateFork,
    } = options
    const launchKey = launchContext && backend.launchKey ? backend.launchKey(launchContext) : undefined
    let launched = false
    const strict = external !== undefined
    const accountChanged = () => accountEpoch(backend.providerID) !== expectedEpoch
    const accountChangedError = () => new Error(`Active ${backend.name} account changed`)
    const setupAbort = new AbortController()
    const pendingConnect = { providerID: backend.providerID, controller: setupAbort }
    pendingConnects.add(pendingConnect)
    const setupSignal = AbortSignal.any([signal, setupAbort.signal])
    try {
    if (accountChanged()) throw accountChangedError()
    if (verifyAccount) await verifyAccount()
    const targetKey = (id: string, directory = cwd) =>
      peerScopeKey(backend.id, directory, id, account?.key, options.workspaceID)
    const savedKey = saved ? targetKey(saved.value.sessionId, saved.value.cwd) : undefined
    const currentTargetKey = saved ? targetKey(saved.value.sessionId) : undefined
    const isCheckpointValid = () =>
      savedKey !== undefined &&
      currentTargetKey !== undefined &&
      (saved?.targetKey === undefined || saved.targetKey === savedKey) &&
      (launchKey === undefined || saved?.value.launchKey === launchKey) &&
      !invalidatedSessions.has(savedKey) &&
      !invalidatedSessions.has(currentTargetKey)
    const resumeTarget = isCheckpointValid() ? saved!.value : external ? { sessionId: external.sessionId } : undefined
    const targetSessionId = resumeTarget?.sessionId
    let owner = sessions.get(sessionID)
    if (
      owner &&
      (owner.closed ||
        isOwnerInvalidated(owner) ||
        owner.targetKey !== targetKey(owner.peer.sessionId))
    ) {
      await remove(sessionID, owner)
      owner = undefined
    }
    if (owner && (!targetSessionId || owner.cwd !== cwd || owner.peer.sessionId !== targetSessionId)) {
      await remove(sessionID, owner)
      owner = undefined
    }
    if (owner && launchKey !== undefined && owner.launchKey !== launchKey) {
      await remove(sessionID, owner)
      owner = undefined
    }
    if (owner && matchBridge && owner.bridge?.fingerprint !== bridgeSelection?.fingerprint) {
      await remove(sessionID, owner)
      owner = undefined
    }
    const client: Client = {
      requestPermission: cancelled,
      sessionUpdate: () => {},
      createElicitation: cancelElicitation,
    }
    const open = async (resume?: {
      sessionId: string
      legacy?: boolean
      fork?: { readonly messageId?: string; readonly perTurn?: boolean }
    }) => {
      setupSignal.throwIfAborted()
      if (accountChanged()) throw accountChangedError()
      const openedAtInvalidationSeq = invalidationSeq
      const avoidNames = bridgeSelection ? await workspaceMcpServerNames(cwd) : undefined
      const bridge = bridgeSelection
        ? await AcpToolBridge.start(bridgeSelection, backend.bridgeToolMeta, { avoidNames })
        : undefined
      const instructions = bridge && AcpToolBridge.routingInstructions(bridge.toolNames, { bridgeName: bridge.name })
      const systemPromptMeta = backend.systemPromptMeta
      let metadataSent = false
      let advertisedCommands:
        | { sessionId: string; commands: readonly AdvertisedCommand[]; names: ReadonlySet<string> }
        | undefined
      let peer: Peer
      let connectTimeout: ReturnType<typeof setTimeout> | undefined
      try {
        connectTimeout = setTimeout(() => {
          const timeout = new Error("ACP setup timed out")
          timeout.name = "TimeoutError"
          setupAbort.abort(timeout)
        }, SETUP_MS)
        connectTimeout.unref?.()
        peer = await backend.connect(
          backend.command,
          cwd,
          {
            requestPermission: (request) => client.requestPermission(request),
            createElicitation: (request) => client.createElicitation?.(request) ?? cancelElicitation(),
            sessionUpdate: (event) => {
              if (event.update.sessionUpdate === "available_commands_update" && (!peer || peer.sessionId === event.sessionId)) {
                const commands = normalizeAdvertisedCommands(event.update.availableCommands)
                advertisedCommands = {
                  sessionId: event.sessionId,
                  commands,
                  names: new Set(commands.map((command) => command.name)),
                }
                if (peer && sessions.get(sessionID)?.peer === peer) setAdvertisedCommands(sessionID, commands)
              }
              return client.sessionUpdate(event)
            },
          },
          setupSignal,
          resume,
          bridge ? [bridge.mcpServer] : undefined,
          account?.env,
          instructions && systemPromptMeta
            ? (initialized) => {
                if (initialized.agentCapabilities?.mcpCapabilities?.http !== true) return
                const meta = systemPromptMeta(initialized, instructions)
                metadataSent = meta !== undefined
                return meta
              }
            : undefined,
          launchContext,
        )
      } catch (error) {
        await bridge?.close()
        throw error
      } finally {
        clearTimeout(connectTimeout)
      }
      if (setupSignal.aborted || accountChanged()) {
        await Promise.allSettled([peer.close(), bridge?.close()])
        throw accountChanged() ? accountChangedError() : (setupSignal.reason ?? new Error("ACP connection aborted"))
      }
      if (verifyAccount) {
        try {
          await verifyAccount()
        } catch (error) {
          await Promise.allSettled([peer.close(), bridge?.close()])
          throw error
        }
      }
      const routingOffered = metadataSent && !!bridge && peer.mcpServers.includes(bridge.name)
      const launch =
        peer.launch?.metadata === undefined
          ? undefined
          : { ...peer.launch.metadata, systemPromptAppend: metadataSent, routingOffered }
      const entry: SessionOwner = {
        targetKey: targetKey(peer.sessionId),
        cwd,
        providerID: backend.providerID,
        peer,
        client,
        bridge,
        routingOffered,
        ...(launchKey === undefined && peer.launch?.key === undefined
          ? {}
          : { launchKey: launchKey ?? peer.launch?.key }),
        ...(launch === undefined ? {} : { launch }),
        commands: () => advertisedCommands?.sessionId === peer.sessionId ? advertisedCommands.names : undefined,
        advertisedCommands: () =>
          advertisedCommands?.sessionId === peer.sessionId ? advertisedCommands.commands : undefined,
        closed: false,
        activeTurns: 0,
        openedAtInvalidationSeq,
      }
      sessions.set(sessionID, entry)
      if (advertisedCommands?.sessionId === peer.sessionId) setAdvertisedCommands(sessionID, advertisedCommands.commands)
      launched = true
      void peer.closed
        .then(() => {
          entry.closed = true
          return remove(sessionID, entry)
        })
        .catch(() => {})
      return entry
    }
    let offset = isCheckpointValid() ? saved!.offset : 0
    let resumed = owner !== undefined
    const rebuild = () => {
      setupSignal.throwIfAborted()
      if (accountChanged()) throw accountChangedError()
      // Restoration has not sent a prompt or enabled tools, so rebuilding is safe.
      offset = 0
      resumed = false
      return open()
    }
    const restorePeer = async () => {
      if (!resumeTarget) {
        if (strict) throw new Error("External ACP session target is unavailable")
        return rebuild()
      }
      let restored: Awaited<ReturnType<typeof open>>
      try {
        restored = await open(resumeTarget)
      } catch (error) {
        if (strict || setupSignal.aborted || accountChanged()) throw error
        return rebuild()
      }
      if ((!strict && !isCheckpointValid()) || isOwnerInvalidated(restored)) {
        await remove(sessionID, restored)
        if (strict) throw new Error("External ACP session was invalidated; refusing to create a replacement session")
        return rebuild()
      }
      // A checkpoint from a mode-capable session cannot continue on a peer that lost its mode selector.
      if (saved?.value.agentMode === true && restored.peer.selectAgent === undefined) {
        await remove(sessionID, restored)
        if (strict) throw new Error("ACP agent lost mode selection support for resumed session")
        return rebuild()
      }
      resumed = true
      return restored
    }
    const bounded = async (peer: Peer, action: () => Promise<void>, timeout: string) => {
      setupSignal.throwIfAborted()
      const limit = AbortSignal.any([setupSignal, AbortSignal.timeout(SETUP_MS)])
      let onAbort: (() => void) | undefined
      try {
        await Promise.race([
          action(),
          new Promise<never>((_, reject) => {
            onAbort = () => {
              if (setupSignal.aborted) {
                void peer.close().catch(() => {})
                reject(accountChanged() ? accountChangedError() : setupSignal.reason)
                return
              }
              reject(new Error(timeout))
            }
            limit.addEventListener("abort", onAbort, { once: true })
          }),
        ])
      } finally {
        if (onAbort) limit.removeEventListener("abort", onAbort)
      }
    }
    // The model is configured first, so the agent's mode is never applied to a peer that rejected the model.
    const configure = async (peer: Peer) => {
      setupSignal.throwIfAborted()
      if (modelID !== undefined) {
        await bounded(
          peer,
          async () => {
            if (!peer.select) throw new Error("ACP agent does not provide model selection")
            await peer.select(modelID, effort)
          },
          `Timed out selecting ACP model ${modelID}`,
        )
      }
      // Peers without mode support keep the OpenCode agent instructions; only a peer that offers the hook is synchronized.
      if (agent !== undefined && peer.selectAgent) {
        const selectAgent = peer.selectAgent
        await bounded(peer, () => selectAgent(agent, toolPolicy), `Timed out selecting ACP agent ${agent}`)
      }
    }
    const invalidatedOwner = (candidate: NonNullable<typeof owner>) =>
      isOwnerInvalidated(candidate) || (offset > 0 && !isCheckpointValid())
    const fullTipFork = fork !== undefined && (fork.fullTip || fork.messageId === undefined)
    const canFork = fork !== undefined && (fullTipFork || backend.perTurnFork === true)
    if (fork && canFork) {
      if (owner) {
        await remove(sessionID, owner)
        owner = undefined
      }
      try {
        const opened = await open({
          sessionId: fork.sourceSessionId,
          ...(fork.legacy === undefined ? {} : { legacy: fork.legacy }),
          fork:
            fork.messageId && !fullTipFork
              ? { messageId: fork.messageId, perTurn: backend.perTurnFork === true }
              : {},
        })
        if (validateFork && !(await validateFork())) {
          await remove(sessionID, opened)
          throw new Error("ACP forked session is stale because the parent changed during fork")
        }
        try {
          if (isOwnerInvalidated(opened)) throw new Error("ACP forked session was invalidated during setup")
          await configure(opened.peer)
          if (fork.requireAgentMode && opened.peer.selectAgent === undefined)
            throw new Error("ACP agent lost mode selection support for forked session")
        } catch (error) {
          await remove(sessionID, opened)
          throw error
        }
        if (opened.closed || setupSignal.aborted || accountChanged()) {
          await remove(sessionID, opened)
          throw accountChanged() ? accountChangedError() : (setupSignal.reason ?? new Error("ACP setup aborted"))
        }
        if (verifyAccount) {
          try {
            await verifyAccount()
          } catch (error) {
            await remove(sessionID, opened)
            throw error
          }
        }
        clearTimeout(opened.idle)
        opened.idle = undefined
        opened.retiring = false
        opened.activeTurns += 1
        return { owner: opened, offset: fork.offset, resumed: true, launched: true, forked: true }
      } catch (error) {
        if (setupSignal.aborted || accountChanged()) throw error
        // Native fork is an optimization over the ordinary bounded-history rebuild. Capability loss,
        // an unknown turn id, or a rejected fork falls back cleanly before any prompt is sent.
      }
    }
    const forked = false
    if (!owner) owner = resumeTarget ? await restorePeer() : await rebuild()
    clearTimeout(owner.idle)
    owner.idle = undefined
    owner.retiring = false
    try {
      await configure(owner.peer)
      if (invalidatedOwner(owner)) {
        await remove(sessionID, owner)
        if (strict) throw new Error("External ACP session was invalidated during setup")
        owner = await rebuild()
        await configure(owner.peer)
      }
    } catch (error) {
      if (setupSignal.aborted || accountChanged()) throw error
      if (invalidatedOwner(owner)) {
        // The reused peer's checkpoint was invalidated during setup (for example by a late
        // refusal from a prior steered RPC). Rebuild fresh from history without session/resume.
        await remove(sessionID, owner)
        if (strict) throw new Error("External ACP session was invalidated during setup")
        owner = await rebuild()
        await configure(owner.peer)
      } else {
        if ((!offset && !strict) || !invalidSession(error)) throw error
        // The saved ACP session may have outlived this process. Reconnect first, and only
        // rebuild from OpenCode history when the peer no longer knows the session (never for strict external sessions).
        await remove(sessionID, owner)
        owner = await restorePeer()
        try {
          await configure(owner.peer)
          if (invalidatedOwner(owner)) {
            await remove(sessionID, owner)
            if (strict) throw new Error("External ACP session was invalidated during setup")
            owner = await rebuild()
            await configure(owner.peer)
          }
        } catch (again) {
          if (setupSignal.aborted || accountChanged()) throw again
          if (invalidatedOwner(owner)) {
            await remove(sessionID, owner)
            if (strict) throw new Error("External ACP session was invalidated during setup")
            owner = await rebuild()
            await configure(owner.peer)
          } else {
            if (strict || !offset || !invalidSession(again)) throw again
            await remove(sessionID, owner)
            owner = await rebuild()
            await configure(owner.peer)
          }
        }
      }
    }
    if (owner.closed || setupSignal.aborted || accountChanged()) {
      await remove(sessionID, owner)
      throw accountChanged() ? accountChangedError() : (setupSignal.reason ?? new Error("ACP setup aborted"))
    }
    if (verifyAccount) {
      try {
        await verifyAccount()
      } catch (error) {
        await remove(sessionID, owner)
        throw error
      }
    }
    clearTimeout(owner.idle)
    owner.activeTurns += 1
    return { owner, offset, resumed, launched, forked }
    } finally {
      pendingConnects.delete(pendingConnect)
    }
  }
  const resolveBridgeLaunch = Effect.fnUntraced(function* (options: {
    readonly sessionID: SessionSchema.ID
    readonly agent: Agent.ID
    readonly toolPolicy?: PermissionPolicy.Policy
    readonly model: Model.Ref
    readonly backendID: string
    readonly messages: readonly SessionMessage.Info[]
  }) {
    const selectedAgent = Option.isSome(agentRegistry) ? yield* agentRegistry.value.resolve(options.agent) : undefined
    const currentSession = yield* store.get(options.sessionID).pipe(Effect.orElseSucceed(() => undefined))
    const subagentLimitReached =
      currentSession !== undefined && Option.isSome(configService)
        ? (yield* SubagentDepth.reached(currentSession, store, configService.value).pipe(
            Effect.orElseSucceed(() => undefined),
          )) !== undefined
        : currentSession?.parentID !== undefined
    const subagents =
      selectedAgent && Option.isSome(agentRegistry) && !subagentLimitReached
        ? SubagentTool.availableSubagents(yield* agentRegistry.value.list(), selectedAgent)
        : undefined
    const runContextHooks =
      Option.isSome(pluginHooks) && (yield* pluginHooks.value.has("session", "context", options.model.providerID))
    const side = !!currentSession?.fork && (yield* store.sideParent(options.sessionID)) !== undefined
    const baseBridgeSelection = Option.isSome(toolRegistry)
      ? yield* AcpToolBridge.select(toolRegistry.value, options.toolPolicy, subagents, {
          includeSubagentList: !runContextHooks,
          side,
        })
      : undefined
    const evaluateContext = (messages: readonly SessionMessage.Info[]) =>
      Effect.gen(function* () {
        if (!Option.isSome(pluginHooks)) {
          return { selection: baseBridgeSelection, contextInstructions: undefined as string | undefined }
        }
        const active = yield* pluginHooks.value.has("session", "context", options.model.providerID)
        if (!active) {
          return { selection: baseBridgeSelection, contextInstructions: undefined as string | undefined }
        }
        const { given, tools: hookTools } = AcpToolBridge.prepareContextTools(baseBridgeSelection)
        const hookMessages = messages.flatMap((message) =>
          toLLMMessages([message], options.model, options.model.providerID, undefined, undefined, options.backendID).map(
            (item) =>
              SessionHookMessage.toHook(
                message.metadata === undefined || item.id !== message.id ? item : { ...item, metadata: message.metadata },
              ),
          ),
        )
        const shaped = yield* pluginHooks.value.trigger("session", "context", {
          sessionID: options.sessionID,
          agent: options.agent,
          model: options.model,
          system: [],
          messages: hookMessages,
          options: {},
          tools: hookTools,
        })
        const selection = AcpToolBridge.applyContextTools(baseBridgeSelection, given, shaped.tools, subagents)
        const systemText = shaped.system
          .map((part) => (typeof part?.text === "string" ? part.text.trim() : ""))
          .filter(Boolean)
          .join("\n\n")
        return { selection, contextInstructions: systemText || undefined }
      })
    const initialContext = runContextHooks
      ? yield* evaluateContext(options.messages)
      : { selection: baseBridgeSelection, contextInstructions: undefined }
    const bridgeSelection = initialContext.selection
    const contextInstructions = initialContext.contextInstructions
    const originalToolNames = bridgeSelection
      ? new Set(Array.from(bridgeSelection.byName.values(), (item) => item.name))
      : undefined
    const launchContext: AcpBackend.LaunchContext = {
      purpose: "session",
      agent: options.agent,
      toolPolicy: options.toolPolicy,
      ...(bridgeSelection
        ? {
            bridgeTools: new Set([...bridgeSelection.byName.keys(), ...(originalToolNames ?? [])]),
            ...(originalToolNames ? { originalToolNames } : {}),
          }
        : {}),
      subagentLimitReached,
    }
    const executeTool = bridgeSelection
      ? Array.from(bridgeSelection.byName.entries()).find(([, item]) => item.name === "execute")?.[0]
      : undefined
    const mcpInstructions =
      bridgeSelection && Option.isSome(mcpInstructionsService)
        ? yield* mcpInstructionsService.value.render(
            {
              definitions: Array.from(bridgeSelection.byName.values()),
              codeModeCatalog: executeTool !== undefined ? bridgeSelection.snapshot.codeModeCatalog : undefined,
            },
            executeTool ? { executeTool } : undefined,
          )
        : undefined
    return {
      launchContext,
      bridgeSelection,
      contextInstructions,
      executeTool,
      mcpInstructions,
      evaluateContext,
      subagentLimitReached,
    }
  })

  yield* Effect.addFinalizer(() => {
    closing = true
    for (const pending of [...pendingConnects]) {
      pending.controller.abort(new Error("ACP runtime closed"))
    }
    return Effect.promise(() => Promise.all([...sessions.keys()].map((id) => remove(id))))
  })
  yield* bus.subscribe([SessionEvent.Deleted, SessionEvent.Moved]).pipe(
    Stream.runForEach((event) => {
      if (event.type === "session.moved") {
        const destination = LocationServiceMap.canonical(event.data.location)
        if (destination.directory === self.directory && destination.workspaceID === self.workspaceID) return Effect.void
      }
      // SessionProjector updates bindings and reverse claims transactionally. Only close the live peer here.
      return Effect.promise(() => remove(event.data.sessionID))
    }),
    Effect.forkScoped({ startImmediately: true }),
  )
  const unlistenSwitch = yield* bus.listen((event) => {
    if (event.type !== Credential.Event.Switched.type) return Effect.void
    const integrationID = (event.data as { readonly integrationID?: string }).integrationID
    if (typeof integrationID === "string") handleAccountSwitch(integrationID)
    return Effect.void
  })
  yield* Effect.addFinalizer(() => unlistenSwitch)
  yield* bus.subscribe(Credential.Event.Switched).pipe(
    Stream.runForEach((event) => {
      const targets = [...sessions.entries()].filter(([, owner]) => owner.providerID === event.data.integrationID)
      if (!targets.length) return Effect.void
      return Effect.promise(() => Promise.all(targets.map(([id, owner]) => remove(id, owner)))).pipe(Effect.asVoid)
    }),
    Effect.forkScoped({ startImmediately: true }),
  )
  const run = Effect.fn("SessionAcpTurn.run")(function* (input: Input) {
    const fragmentScope = yield* Effect.scope
    const initialAssistantMessageID = input.retryBoundary?.assistantMessageID ?? SessionMessage.ID.create()
    const initialStarted = yield* Clock.currentTimeMillis
    const initialStart = input.retryBoundary ? input.startSnapshot : undefined
    const initialSnapshot = { value: initialStart as Snapshot.ID | undefined }
    const initialAssistantMetadata: Record<string, unknown> = { acpBackend: input.backend.id }
    const retryRange = (boundary: Pick<RetryBoundary, "start" | "snapshot" | "files">): AcpFileRange => ({
      ...(boundary.start === undefined ? {} : { start: boundary.start }),
      ...(boundary.snapshot === undefined ? {} : { snapshot: boundary.snapshot }),
      ...(boundary.files === undefined ? {} : { files: boundary.files }),
    })
    const priorRetryRanges = () =>
      input.retryBoundary ? [...(input.retryBoundary.ranges ?? []), retryRange(input.retryBoundary)] : []
    const key = mappingKey(input.sessionID, input.backend.id)
    const recoveryBaseKey = resumeKey(input.sessionID, input.backend.id)
    const revertMarkerKey = revertKey(input.sessionID)
    const extContextKey = externalContextKey(input.sessionID, input.backend.id)
    const pending = pendingKey(input.sessionID)
    const retryKey = retryBoundaryKey(input.sessionID)
    const mapping = Schema.decodeUnknownOption(Mapping)(yield* kv.get(key))
    const savedExternalContext = Schema.decodeUnknownOption(ExternalContextState)(yield* kv.get(extContextKey))
    const externalBindingRaw = yield* kv.get(externalBindingKey(input.sessionID))
    const externalBindingDecoded = Schema.decodeUnknownOption(ExternalBinding)(externalBindingRaw)
    const externalTargetOwner = Option.isSome(externalBindingDecoded)
      ? yield* kv.get(
          externalTargetKey(
            externalBindingDecoded.value.backendID,
            canonicalPath(externalBindingDecoded.value.cwd),
            externalBindingDecoded.value.sessionId,
            externalBindingDecoded.value.accountKey,
            externalBindingDecoded.value.workspaceID,
          ),
        )
      : undefined
    const currentSession = yield* store.get(input.sessionID).pipe(Effect.orElseSucceed(() => undefined))
    const side = !!currentSession?.fork && (yield* store.sideParent(input.sessionID)) !== undefined
    const isExternalSession = currentSession?.metadata?.acpExternal !== undefined || externalBindingRaw !== undefined
    const workspaceID = currentSession?.location.workspaceID ?? self.workspaceID
    const allowCwdChange = !isExternalSession
    const savedCheckpoint = acceptMigratedCheckpoint(
      checkpoint(
        input.prior,
        input.backend.id,
        input.cwd,
        input.sessionID,
        Option.getOrUndefined(mapping),
        input.account?.key,
        { allowCwdChange },
      ),
      input,
      workspaceID,
      allowCwdChange,
    )
    const recoveryRaw = yield* kv.get(recoveryBaseKey)
    const recovery = acceptMigratedCheckpoint(
      resumeCheckpoint(
        input.prior,
        input.backend.id,
        input.cwd,
        input.sessionID,
        recoveryRaw,
        input.account?.key,
        { allowCwdChange },
      ),
      input,
      workspaceID,
      allowCwdChange,
    )
    const revertPending =
      (yield* kv.get(revertMarkerKey)) !== undefined &&
      (yield* kv.get(revertHandledKey(input.sessionID, input.backend.id))) === undefined
    const toolBatchSplitEnabled = Option.isSome(flagService)
      ? yield* flagService.value.enabled("acp_tool_batch_split")
      : true
    const revertNeedsFork = revertPending && !isExternalSession
    let savedForRun = revertNeedsFork ? undefined : (recovery ?? savedCheckpoint)
    let forkPlan: NativeForkPlan | undefined
    const needsFork =
      revertNeedsFork || (savedForRun === undefined && !!currentSession?.fork && !side && !isExternalSession)
    if (needsFork) {
      const rawRecovery = recoveryRaw
        ? Option.getOrUndefined(Schema.decodeUnknownOption(ResumeCheckpoint)(recoveryRaw))
        : undefined
      let sourceSessionId: string | undefined
      if (revertNeedsFork) {
        if (Option.isSome(mapping) && (mapping.value.accountKey ?? undefined) === input.account?.key)
          sourceSessionId = mapping.value.sessionId
        if (
          !sourceSessionId &&
          rawRecovery &&
          rawRecovery.openCodeSessionID === input.sessionID &&
          rawRecovery.cwd === input.cwd &&
          (rawRecovery.accountKey ?? undefined) === input.account?.key
        )
          sourceSessionId = rawRecovery.sessionId
      }
      const lastCompaction = input.prior.findLastIndex(
        (message) => message.type === "compaction" && message.status === "completed",
      )
      let anchorIndex = -1
      let anchor: SessionMessage.Assistant | undefined
      let anchorValue: CheckpointValue | undefined
      for (let index = input.prior.length - 1; index > lastCompaction; index--) {
        const message = input.prior[index]
        if (message?.type !== "assistant" || backendOf(message) !== input.backend.id) continue
        const value = Option.getOrUndefined(Schema.decodeUnknownOption(Checkpoint)(message.native?.acp))
        if (!value?.sessionId) continue
        if (canonicalPath(value.cwd) !== canonicalPath(input.cwd)) continue
        if ((value.accountKey ?? undefined) !== input.account?.key) continue
        anchorIndex = index
        anchor = message
        anchorValue = value
        break
      }
      if (anchor && anchorValue) {
        const anchorMessageId =
          anchorValue.messageId ??
          (typeof anchor.native?.acpMessageId === "string" && anchor.native.acpMessageId.length > 0
            ? anchor.native.acpMessageId
            : undefined)
        const fromFork = !!currentSession?.fork && !revertNeedsFork
        let allowed = true
        if (fromFork) {
          sourceSessionId = anchorValue.sessionId
          const parentID = currentSession!.fork!.sessionID
          const parent = yield* store.get(parentID).pipe(Effect.orElseSucceed(() => undefined))
          const parentBindingRaw = yield* kv.get(externalBindingKey(parentID))
          if (parent?.metadata?.acpExternal !== undefined || parentBindingRaw !== undefined) {
            const parentBinding = Option.getOrUndefined(Schema.decodeUnknownOption(ExternalBinding)(parentBindingRaw))
            const parentMeta = Option.getOrUndefined(
              Schema.decodeUnknownOption(ExternalMetadata)(parent?.metadata?.acpExternal),
            )
            const workspaceID = currentSession!.location.workspaceID ?? self.workspaceID
            allowed =
              parentBinding !== undefined &&
              parentBinding.backendID === input.backend.id &&
              canonicalPath(parentBinding.cwd) === canonicalPath(input.cwd) &&
              (parentBinding.workspaceID ?? undefined) === (workspaceID ?? undefined) &&
              (parentBinding.accountKey ?? undefined) === input.account?.key &&
              parentBinding.sessionId === anchorValue.sessionId &&
              (!parentMeta ||
                (parentMeta.backendID === parentBinding.backendID &&
                  parentMeta.sessionId === parentBinding.sessionId))
            if (allowed && parentBinding) {
              const owner = yield* kv.get(
                externalTargetKey(
                  parentBinding.backendID,
                  canonicalPath(parentBinding.cwd),
                  parentBinding.sessionId,
                  parentBinding.accountKey,
                  parentBinding.workspaceID,
                ),
              )
              allowed = owner === parentID
            }
          }
        }
        if (allowed && fromFork) {
          // A fork can only inherit the parent's native session when no ancestor still has a
          // revert this backend has not resolved; its native history may contain reverted turns.
          let ancestorID: SessionSchema.ID | undefined = currentSession!.fork!.sessionID
          const visited = new Set<SessionSchema.ID>()
          while (ancestorID && !visited.has(ancestorID)) {
            visited.add(ancestorID)
            const ancestor: SessionSchema.Info | undefined = yield* store
              .get(ancestorID)
              .pipe(Effect.orElseSucceed(() => undefined))
            if (!ancestor) break
            const pendingRevert =
              (yield* kv.get(revertKey(ancestorID))) !== undefined &&
              (yield* kv.get(revertHandledKey(ancestorID, input.backend.id))) === undefined
            if (ancestor.revert !== undefined || pendingRevert) {
              allowed = false
              break
            }
            ancestorID = ancestor.fork?.sessionID
          }
        }
        let fullTip = false
        let parentFork: NativeForkPlan["parentFork"]
        if (allowed && fromFork) {
          const parentID = currentSession!.fork!.sessionID
          const parentState = yield* parentForkState(parentID, input.backend.id)
          const lastParent = parentState?.messages.at(-1)
          fullTip =
            parentState !== undefined &&
            !parentState.running &&
            parentState.active === 0 &&
            parentState.parent.revert === undefined &&
            Option.isSome(parentState.mapping) &&
            parentState.mapping.value.sessionId === anchorValue.sessionId &&
            parentState.mapping.value.cursor === anchorValue.cursor &&
            (parentState.mapping.value.accountKey ?? undefined) === input.account?.key &&
            anchorIndex === input.prior.length - 1 &&
            lastParent?.type === "assistant" &&
            lastParent.id === anchorValue.cursor
          if (fullTip && parentState) parentFork = { sessionID: parentID, fingerprint: parentState.fingerprint }
        }
        if (allowed && !anchorMessageId) {
          allowed = !revertNeedsFork && fullTip
        }
        if (allowed && sourceSessionId) {
          forkPlan = {
            sourceSessionId,
            ...(anchorMessageId ? { messageId: anchorMessageId } : {}),
            fullTip: fromFork && fullTip,
            legacy: anchorValue.legacy,
            offset: anchorIndex + 1,
            anchorID: anchor.id,
            prefix: fingerprint(input.prior.slice(0, anchorIndex)),
            reply: fingerprint(anchor.content),
            checkpoint: anchorValue,
            requireAgentMode: anchorValue.agentMode === true,
            ...(parentFork ? { parentFork } : {}),
          }
        }
      }
    }
    const { launchContext, bridgeSelection, contextInstructions, executeTool, mcpInstructions, evaluateContext, subagentLimitReached } =
      yield* resolveBridgeLaunch({
        sessionID: input.sessionID,
        agent: input.agent,
        toolPolicy: input.toolPolicy,
        model: input.model,
        backendID: input.backend.id,
        messages: [...input.prior, ...input.current],
      })
    const context = yield* Effect.context<never>()
    const runEffect = Effect.runPromiseWith(context)
    const makePublisher = (
      assistantMessageID: SessionMessage.ID,
      started: number,
      startSnapshot: Snapshot.ID | undefined,
      extraMetadata?: Record<string, unknown>,
      pendingSnapshot?: Effect.Effect<Snapshot.ID | undefined>,
      assistantMetadata?: Record<string, unknown>,
    ) =>
      createStreamEventPublisher(bus, {
        ...input,
        assistantMessageID,
        started,
        metadataKey: input.backend.providerID,
        assistantMetadata: assistantMetadata ?? { acpBackend: input.backend.id, ...extraMetadata },
        pendingSnapshot: pendingSnapshot ?? Effect.succeed(startSnapshot),
        fragmentScope,
      })
    type Segment = {
      readonly assistantMessageID: SessionMessage.ID
      readonly started: number
      startSnapshot: Snapshot.ID | undefined
      originRpcSeq: number
      readonly publisher: ReturnType<typeof createStreamEventPublisher>
      output?: ReturnType<typeof output>
      readonly activeBridgeCalls: Set<string>
      readonly outstandingRpcs: Set<number>
      activityVersion: number
      produced: boolean
      hadBridgeTool: boolean
      ended: boolean
      usageFinalized: boolean
      terminalPublished: boolean
      provisionalTerminal: boolean
      refused: boolean
      hasLateOutput: boolean
      lastMessageId?: string
      usageUpdate?: UsageSnapshot
      rpcUsage?: PromptUsage
      ambiguousRunStartMessageID?: SessionMessage.ID
      deferredClose?: {
        readonly boundarySnapshot: Snapshot.ID | undefined
        readonly prevFiles: readonly RelativePath[] | undefined
        readonly finish?: "stop" | "length" | "content-filter" | "tool-calls"
        readonly rawFinish?: string
      }
      finalHash?: string
    }
    type ExpectedEntry =
      | { readonly id: string; readonly hash: string }
      | { readonly id: string; readonly segment: Segment }
    const initialSegment: Segment = {
      assistantMessageID: initialAssistantMessageID,
      started: initialStarted,
      startSnapshot: initialStart,
      originRpcSeq: 1,
      publisher: makePublisher(
        initialAssistantMessageID,
        initialStarted,
        initialStart,
        undefined,
        Effect.sync(() => initialSnapshot.value),
        initialAssistantMetadata,
      ),
      activeBridgeCalls: new Set(),
      outstandingRpcs: new Set([1]),
      activityVersion: 0,
      produced: false,
      hadBridgeTool: false,
      ended: false,
      usageFinalized: false,
      terminalPublished: false,
      provisionalTerminal: false,
      refused: false,
      hasLateOutput: false,
    }
    let currentSegment: Segment = initialSegment
    let initialRpcSegment: Segment = initialSegment
    const openSegments: Segment[] = [initialSegment]
    let unsentSteer: readonly SessionMessage.Info[] | undefined
    const dispatchedSteerIDs: SessionMessage.ID[] = []
    const confirmedSteerIDs = new Set<SessionMessage.ID>()
    const rejectedSteers: Array<{
      readonly ids: readonly SessionMessage.ID[]
      readonly error: { readonly type: "unknown"; readonly message: string }
    }> = []
    const rejectedSteerIDs = new Set<SessionMessage.ID>()
    let permissionCancelled = false
    const permissionCorrections: string[] = []
    let steeredThisRunOuter = false
    let steeredSinceSegmentStartOuter = false
    let segmentOverlappedSteer = false
    // True when post-steer work was accepted onto the pre-steer segment before it could
    // roll over (for example a new tool started while an older tool was still running).
    let steerBoundaryDirty = false
    const steeredIDsSinceLastRolloverOuter: string[] = []
    const steerStartSnapshots = new Map<string, Snapshot.ID>()
    const unsentKey = unsentSteerKey(input.sessionID)
    const currentInputIDsList = input.current.map((message) => message.id)
    const expectedEntries: ExpectedEntry[] = [
      ...input.prior.map((message) => ({ id: message.id, hash: fingerprint([message]) })),
      ...input.current.map((message) => ({ id: message.id, hash: fingerprint([message]) })),
      { id: initialAssistantMessageID, segment: initialSegment },
    ]
    const trace =
      process.env.OPENCODE_ACP_TRACE === "1"
        ? (stage: string, metadata?: Record<string, unknown>) =>
            Effect.runSyncWith(context)(
              Effect.logInfo("ACP prompt trace", {
                sessionID: traceID(input.sessionID),
                assistantMessageID: currentSegment.assistantMessageID,
                stage,
                ...metadata,
              }),
            )
        : undefined
    const writes = orderedWrites()
    const enqueue = (effect: Effect.Effect<unknown>) => writes.enqueue(() => runEffect(effect))
    const drainWrites = async () => {
      while (true) {
        const pending = writes.drain()
        await pending
        if (writes.drain() === pending) return
      }
    }
    const snapshotDiff = (from: Snapshot.ID | undefined, to: Snapshot.ID | undefined) =>
      Effect.gen(function* () {
        if (!from || !to) return undefined
        if (from === to) return []
        return yield* snapshots.files({ from, to }).pipe(Effect.orElseSucceed(() => undefined))
      })
    type RpcRecord = {
      readonly seq: number
      owner: Segment | undefined
      settled: boolean
      written: boolean
      usage?: PromptUsage
      refused?: boolean
    }
    const rpcRecords = new Map<number, RpcRecord>([
      [1, { seq: 1, owner: initialSegment, settled: false, written: true }],
    ])
    let recoveredPrimaryUsage: PromptUsage
    let failureUsageFinalized = false
    let task:
      | Promise<{
          peer: Peer
          owner: SessionOwner
          effectivePrior: readonly SessionMessage.Info[]
          response: PromptResponse
          usage: PromptUsage
          usageUpdate?: UsageSnapshot
          segmentUsageUpdate?: UsageSnapshot
          mcpInstructions?: string
          runtimeInstructions?: string
          contextInstructions?: string
          instructionsHash?: string
          instructionsSent: boolean
          messageId?: string
          steeredThisRun: boolean
          steeredSinceSegmentStart: boolean
          orderReconcilable: boolean
          steeredIDsSinceLastRollover: readonly string[]
        }>
      | undefined
    let assistantStarted = false
    let dispatched = false
    let retryStartUnverified = Boolean(input.retryBoundary?.unverifiedStart)
    let lateRefreshedStart: Snapshot.ID | undefined
    let retainedRetryBoundary = input.retryBoundary
    const priorRanges = priorRetryRanges()
    const publishedRetryRanges = (segment: Segment) =>
      segment !== initialSegment ? [] : retainedRetryBoundary ? (retainedRetryBoundary.ranges ?? []) : priorRanges
    let scheduledRetry: RetryBoundary | undefined
    yield* Effect.addFinalizer((exit) =>
      scheduledRetry && Exit.isFailure(exit) && Exit.hasInterrupts(exit) && input.interruption?.() !== "shutdown"
        ? Effect.gen(function* () {
            const retry = scheduledRetry!
            const settledSnapshot = retry.snapshot !== undefined ? yield* snapshots.capture() : undefined
            const settledSnapshotUnverified = retry.snapshot !== undefined && settledSnapshot === undefined
            yield* bus.publish(
              SessionEvent.Step.Failed,
              {
                sessionID: input.sessionID,
                ...retry,
                error: { type: "aborted", message: "Step interrupted" },
                native: {
                  acpBackend: input.backend.id,
                  ...((retry.ranges ?? []).length > 0 ? { acpFileRanges: retry.ranges } : {}),
                  ...(retry.unverifiedStart || retryStartUnverified ? { acpStartSnapshotUnverified: true } : {}),
                  ...(settledSnapshot && settledSnapshot !== retry.snapshot
                    ? { acpSettledSnapshot: settledSnapshot }
                    : {}),
                  ...(settledSnapshotUnverified ? { acpSettledSnapshotUnverified: true } : {}),
                },
              },
              { commit: () => kv.remove(retryKey) },
            )
          })
        : Effect.void,
    )

    return yield* Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* () {
        input.onRetryTakeover?.()
        const result = yield* restore(
          Effect.tryPromise({
            try: (interrupt) => {
              // Interactive ACP turns run multi-step tool loops and wait on user permissions, so they have
              // no wall-clock cap; user cancellation and child-process exit remain the terminal bounds.
              const signal = AbortSignal.any([interrupt, writes.signal])
              let releaseExternalTarget: (() => void) | undefined
              let cleanupQuota: AcpBackend.QuotaBanner | undefined
              task = (async () => {
                if (input.unavailable) throw new Error(input.unavailable)
                if (input.account?.unavailable) throw new Error(`Selected ${input.backend.name} account is unavailable`)
                if (revertPending && isExternalSession)
                  throw new Error(
                    `External ${input.backend.name} session cannot continue after reverted messages because the native session still contains them`,
                  )
                const startEpoch = input.accountEpoch ?? accountEpoch(input.backend.providerID)
                const verifyAccount = input.verifyAccount ? () => runEffect(input.verifyAccount!()) : undefined
                const external = resolveExternal({
                  sessionID: input.sessionID,
                  metadata: currentSession?.metadata?.acpExternal,
                  bindingRaw: externalBindingRaw,
                  targetOwner: externalTargetOwner,
                  backend: input.backend,
                  cwd: input.cwd,
                  workspaceID: currentSession?.location.workspaceID ?? self.workspaceID,
                  account: input.account,
                  saved: savedForRun,
                })
                releaseExternalTarget = external
                  ? acquireExternalTarget(external, input.backend.name, input.sessionID)
                  : undefined
                const tools = await input.backend.loadTools()
                signal.throwIfAborted()
                const {
                  owner: selectedOwner,
                  offset,
                  resumed,
                  launched,
                  forked,
                } = await preparePeer({
                  workspaceID: currentSession?.location.workspaceID ?? self.workspaceID,
                  sessionID: input.sessionID,
                  backend: input.backend,
                  cwd: input.cwd,
                  modelID: input.modelID,
                  effort: input.effort,
                  account: input.account,
                  expectedEpoch: startEpoch,
                  verifyAccount,
                  saved: savedForRun,
                  external,
                  signal,
                  bridgeSelection,
                  matchBridge: true,
                  agent: input.agent,
                  toolPolicy: input.toolPolicy,
                  launchContext,
                  ...(forkPlan ? { fork: forkPlan } : {}),
                  ...(forkPlan?.parentFork
                    ? {
                        validateFork: () =>
                          runEffect(
                            parentForkState(forkPlan.parentFork!.sessionID, input.backend.id).pipe(
                              Effect.map(
                                (current) =>
                                  current !== undefined &&
                                  current.fingerprint === forkPlan.parentFork!.fingerprint,
                              ),
                            ),
                          ),
                      }
                    : {}),
                })
                if (needsFork) {
                  if (forked && forkPlan) {
                    const baseCheckpoint: CheckpointValue = {
                      sessionId: selectedOwner.peer.sessionId,
                      openCodeSessionID: input.sessionID,
                      cwd: input.cwd,
                      legacy: selectedOwner.peer.legacy ?? forkPlan.checkpoint.legacy,
                      prefix: forkPlan.prefix,
                      reply: forkPlan.reply,
                      cursor: forkPlan.anchorID,
                      ...(forkPlan.checkpoint.mcpInstructions === undefined
                        ? {}
                        : { mcpInstructions: forkPlan.checkpoint.mcpInstructions }),
                      ...(forkPlan.checkpoint.runtimeInstructions === undefined
                        ? {}
                        : { runtimeInstructions: forkPlan.checkpoint.runtimeInstructions }),
                      ...(forkPlan.checkpoint.contextInstructions === undefined
                        ? {}
                        : { contextInstructions: forkPlan.checkpoint.contextInstructions }),
                      ...(forkPlan.checkpoint.instructionsHash === undefined
                        ? {}
                        : { instructionsHash: forkPlan.checkpoint.instructionsHash }),
                      ...(forkPlan.checkpoint.instructionsSent === undefined
                        ? {}
                        : { instructionsSent: forkPlan.checkpoint.instructionsSent }),
                      ...(forkPlan.messageId === undefined ? {} : { messageId: forkPlan.messageId }),
                      ...(selectedOwner.launchKey === undefined ? {} : { launchKey: selectedOwner.launchKey }),
                      ...(input.account?.key ? { accountKey: input.account.key } : {}),
                      agentMode: selectedOwner.peer.selectAgent !== undefined,
                    }
                    savedForRun = {
                      value: baseCheckpoint,
                      offset: forkPlan.offset,
                      targetKey: selectedOwner.targetKey,
                    }
                    await runEffect(
                      Effect.uninterruptible(
                        Effect.gen(function* () {
                          yield* kv.set(recoveryBaseKey, {
                            ...baseCheckpoint,
                            targetKey: selectedOwner.targetKey,
                          })
                          yield* kv.remove(key)
                          yield* kv.set(revertHandledKey(input.sessionID, input.backend.id), true)
                        }),
                      ),
                    )
                  } else {
                    savedForRun = undefined
                    await runEffect(
                      Effect.uninterruptible(
                        Effect.gen(function* () {
                          yield* kv.remove(key)
                          yield* kv.remove(recoveryBaseKey)
                          yield* kv.set(revertHandledKey(input.sessionID, input.backend.id), true)
                        }),
                      ),
                    )
                  }
                }
                if (launched && selectedOwner.launch) {
                  const log = managedAgentLaunchLog({
                    sessionID: traceID(input.sessionID),
                    resumedExternal: external !== undefined,
                    launch: selectedOwner.launch,
                  })
                  await runEffect(Effect.logInfo(log.message, log.fields))
                }
                const assertAccountCurrent = async () => {
                  if (selectedOwner.closed || accountEpoch(input.backend.providerID) !== startEpoch) {
                    await remove(input.sessionID, selectedOwner)
                    throw new Error(`Active ${input.backend.name} account changed`)
                  }
                  if (!verifyAccount) return
                  try {
                    await verifyAccount()
                  } catch (error) {
                    await remove(input.sessionID, selectedOwner)
                    throw error
                  }
                  if (selectedOwner.closed || accountEpoch(input.backend.providerID) !== startEpoch) {
                    await remove(input.sessionID, selectedOwner)
                    throw new Error(`Active ${input.backend.name} account changed`)
                  }
                }
                const assertSessionCurrent = async () => {
                  if (!input.verifySession) return
                  const ok = await runEffect(input.verifySession(), { signal }).catch(() => false)
                  if (!ok) {
                    await remove(input.sessionID, selectedOwner)
                    throw new Error("Retry cancelled because session configuration changed")
                  }
                }
                let unlistenCommitted: (() => void) | undefined
                let unlistenConfig: Effect.Effect<void> | undefined
                try {
                const peer = selectedOwner.peer
                const offered = selectedOwner.bridge && peer.mcpServers.includes(selectedOwner.bridge.name)
                const matchedExternalContext =
                  external &&
                  Option.isSome(savedExternalContext) &&
                  savedExternalContext.value.sessionId === peer.sessionId &&
                  (savedExternalContext.value.accountKey ?? undefined) === input.account?.key
                    ? savedExternalContext.value
                    : undefined
                const current = offered ? mcpInstructions : undefined
                const recordedMcp = current === undefined ? undefined : fingerprint([current])
                const priorMcpHash = !resumed
                  ? undefined
                  : offset > 0
                    ? (savedForRun?.value.mcpInstructions ?? matchedExternalContext?.mcpInstructions)
                    : matchedExternalContext?.mcpInstructions
                const sendMcp =
                  current !== undefined && (!resumed || priorMcpHash !== recordedMcp)
                    ? current
                    : current === undefined && resumed && priorMcpHash !== undefined
                      ? McpInstructions.REMOVED
                      : undefined
                const recordedContext =
                  contextInstructions === undefined ? undefined : fingerprint([contextInstructions])
                const priorContextHash = !resumed
                  ? undefined
                  : offset > 0
                    ? (savedForRun?.value.contextInstructions ?? matchedExternalContext?.contextInstructions)
                    : matchedExternalContext?.contextInstructions
                const sendContext =
                  contextInstructions !== undefined && (!resumed || priorContextHash !== recordedContext)
                    ? contextInstructions
                    : contextInstructions === undefined && resumed && priorContextHash !== undefined
                      ? CONTEXT_INSTRUCTIONS_REMOVED
                      : undefined
                const hasSkillBridge = Boolean(
                  offered && selectedOwner.bridge?.originalToolNames.has("skill"),
                )
                const effectiveInstructions =
                  hasSkillBridge || input.instructionsWithoutSkillBridge === undefined
                    ? input.instructions
                    : input.instructionsWithoutSkillBridge
                const currentInstructions = effectiveInstructions?.trim() ? effectiveInstructions : undefined
                const recordedInstructions =
                  currentInstructions === undefined ? "" : fingerprint([currentInstructions])
                const priorInstructionsSent = offset === 0 ? false : savedForRun?.value.instructionsSent !== false
                const priorInstructionsHash = !resumed
                  ? undefined
                  : offset > 0
                    ? (savedForRun?.value.instructionsHash ?? matchedExternalContext?.instructionsHash)
                    : matchedExternalContext?.instructionsHash
                const externalUnknownBaseline =
                  external !== undefined &&
                  offset === 0 &&
                  matchedExternalContext !== undefined &&
                  priorInstructionsHash === undefined
                const legacyUnknownBaseline =
                  resumed && priorInstructionsHash === undefined && (priorInstructionsSent || externalUnknownBaseline)
                const sendInstructions =
                  priorInstructionsHash !== undefined
                    ? currentInstructions !== undefined
                      ? priorInstructionsHash !== recordedInstructions
                        ? currentInstructions
                        : undefined
                      : priorInstructionsHash !== ""
                        ? PROJECT_INSTRUCTIONS_REMOVED
                        : undefined
                    : legacyUnknownBaseline
                      ? (currentInstructions ?? PROJECT_INSTRUCTIONS_REMOVED)
                      : !priorInstructionsSent
                        ? currentInstructions
                        : undefined
                const runtime = runtimeInstructions({
                  bridgeName: offered ? selectedOwner.bridge?.name : undefined,
                  bridgeTools: offered ? selectedOwner.bridge?.toolNames : undefined,
                  originalBridgeTools: offered ? selectedOwner.bridge?.originalToolNames : undefined,
                  executeTool,
                  routingOffered: selectedOwner.routingOffered,
                  subagentLimitReached,
                })
                const runtimeHash = fingerprint([runtime])
                const priorRuntimeHash = offset === 0 ? undefined : savedForRun?.value.runtimeInstructions
                let effectivePrior = input.prior
                if (!external && offset === 0 && input.prior.length > 0 && input.current.length > 0) {
                  const latest = transcript(await runEffect(store.context(input.sessionID, "local")))
                  const currentStart = latest.findIndex((message) => message.id === input.current[0]!.id)
                  if (currentStart >= 0) {
                    const refreshed = latest.slice(0, currentStart)
                    if (
                      refreshed.length === input.prior.length &&
                      refreshed.every((message, index) => message.id === input.prior[index]!.id)
                    ) {
                      effectivePrior = refreshed
                      for (let index = 0; index < refreshed.length; index++) {
                        expectedEntries[index] = {
                          id: refreshed[index]!.id,
                          hash: fingerprint([refreshed[index]!]),
                        }
                      }
                    }
                  }
                }
                // An external ACP session already owns its conversation history; never replay local JSON
                // history into it after an interrupted turn or cold resume.
                const promptPrior = external ? [] : effectivePrior.slice(offset)
                const prompt = content(promptPrior, input.current, input.model, peer.image, {
                  audio: peer.audio === true,
                  embeddedContext: peer.embeddedContext === true,
                  backendID: input.backend.id,
                  runtimeInstructions: runtimeHash !== priorRuntimeHash ? runtime : undefined,
                  instructions: sendInstructions,
                  mcpInstructions: sendMcp,
                  contextInstructions: sendContext,
                  agent: { id: input.agent, instructions: input.agentInstructions, system: input.agentSystem },
                  commands: selectedOwner.commands(),
                })
                const nextInstructionsSent =
                  priorInstructionsSent || !sendInstructions?.trim() || prompt.instructionsSent
                const nextInstructionsHash =
                  sendInstructions === undefined
                    ? currentInstructions === undefined
                      ? ""
                      : priorInstructionsHash
                    : prompt.instructionsSent
                      ? recordedInstructions
                      : priorInstructionsHash
                const nextMcpHash = sendMcp === undefined || prompt.mcpInstructionsSent ? recordedMcp : priorMcpHash
                const initialContextHash =
                  sendContext === undefined || prompt.contextInstructionsSent ? recordedContext : priorContextHash
                let activeContextHash = initialContextHash
                const persistExternalContext = (contextHash: string | undefined, mcpHash: string | undefined) => {
                  if (!external) return
                  enqueue(
                    Effect.uninterruptible(
                      contextHash === undefined && mcpHash === undefined && nextInstructionsHash === undefined
                        ? kv.remove(extContextKey)
                        : kv.set(extContextKey, {
                            sessionId: peer.sessionId,
                            ...(input.account?.key ? { accountKey: input.account.key } : {}),
                            ...(contextHash === undefined ? {} : { contextInstructions: contextHash }),
                            ...(mcpHash === undefined ? {} : { mcpInstructions: mcpHash }),
                            ...(nextInstructionsHash === undefined ? {} : { instructionsHash: nextInstructionsHash }),
                          }),
                    ),
                  )
                }
                signal.throwIfAborted()
                if (closing || input.interruption?.() === "shutdown") throw new Error("Step interrupted")
                let configStale = false
                let catalogVersion = 0
                let verifiedCatalogVersion = 0
                let sessionStale = false
                const configMutatingTypes = new Set<string>([
                  Config.Event.Updated.type,
                  Agent.Event.Updated.type,
                  Model.Event.Updated.type,
                  Provider.Event.Updated.type,
                  SessionEvent.AgentSelected.type,
                  SessionEvent.ModelSelected.type,
                  SessionEvent.Permissions.type,
                  SessionEvent.Moved.type,
                  SessionEvent.Deleted.type,
                  SessionEvent.RevertEvent.Staged.type,
                  Credential.Event.Switched.type,
                ])
                const markConfigStale = (event: {
                  readonly type: string
                  readonly data: unknown
                  readonly location?: { readonly directory: string; readonly workspaceID?: string }
                }) => {
                  if (!configMutatingTypes.has(event.type)) return
                  if (
                    event.type === Config.Event.Updated.type ||
                    event.type === Agent.Event.Updated.type ||
                    event.type === Model.Event.Updated.type ||
                    event.type === Provider.Event.Updated.type
                  ) {
                    const loc = event.location
                    if (
                      !loc ||
                      (loc.directory === self.directory &&
                        (loc.workspaceID ?? undefined) === (self.workspaceID ?? undefined))
                    ) {
                      configStale = true
                      catalogVersion += 1
                    }
                    return
                  }
                  if (event.type === Credential.Event.Switched.type) {
                    if ((event.data as { readonly integrationID?: string }).integrationID === input.backend.providerID) {
                      configStale = true
                      sessionStale = true
                    }
                    return
                  }
                  if ((event.data as { readonly sessionID?: string }).sessionID === input.sessionID) {
                    configStale = true
                    sessionStale = true
                  }
                }
                const trackConfigStale =
                  (peer.steer !== undefined && input.steer !== undefined) ||
                  Boolean(input.verifySession) ||
                  Boolean(input.verifyAccount)
                unlistenCommitted = trackConfigStale ? bus.onCommitted(markConfigStale) : undefined
                unlistenConfig = trackConfigStale
                  ? await runEffect(
                      bus.listen((event) => {
                        markConfigStale(event)
                        return Effect.void
                      }),
                    )
                  : undefined
                // Run all async validation (including experimental.model.resolve hooks and fresh launcher
                // profile checks) BEFORE capturing this attempt's starting file snapshot so edits made
                // while a hook waits can never be misattributed to this attempt. Location-wide catalog
                // notifications trigger a bounded re-verification of relevant fields rather than blindly
                // cancelling dispatch when an unrelated provider refreshes.
                for (let pass = 0; pass < 2; pass++) {
                  const targetVersion = catalogVersion
                  await assertSessionCurrent()
                  await assertAccountCurrent()
                  verifiedCatalogVersion = targetVersion
                  if (catalogVersion === verifiedCatalogVersion || sessionStale) break
                }
                signal.throwIfAborted()
                if (closing || input.interruption?.() === "shutdown") throw new Error("Step interrupted")
                if (sessionStale) {
                  await remove(input.sessionID, selectedOwner)
                  throw new Error("Retry cancelled because session configuration changed")
                }
                // Write the durable assistant marker, retire the previous checkpoint, and clear the
                // pending-input marker right before dispatch: a shutdown or crash before this cutoff
                // leaves the prior checkpoint and pending marker intact for safe boot recovery, while
                // any failure after this cutoff never auto-replays an external agent turn.
                await runEffect(
                  Effect.uninterruptible(
                    Effect.gen(function* () {
                      // Capture the true starting snapshot right before dispatch for BOTH initial launch
                      // and retry so user edits made during connect or async hooks are never attributed here.
                      const fresh = yield* snapshots.capture()
                      initialSnapshot.value = fresh
                      initialSegment.startSnapshot = fresh
                      if (fresh === undefined) {
                        initialAssistantMetadata.acpStartSnapshotUnverified = true
                      }
                      let freshBoundary: RetryBoundary | undefined
                      if (retainedRetryBoundary) {
                        if (fresh === undefined) {
                          retryStartUnverified = true
                        }
                        if (priorRanges.length > 0) initialAssistantMetadata.acpFileRanges = priorRanges
                        freshBoundary = {
                          assistantMessageID: initialAssistantMessageID,
                          ...(fresh === undefined ? {} : { start: fresh, snapshot: fresh }),
                          files: [],
                          ...(priorRanges.length === 0 ? {} : { ranges: priorRanges }),
                          ...(fresh === undefined ? { unverifiedStart: true } : {}),
                        }
                        retainedRetryBoundary = freshBoundary
                      }
                      yield* initialSegment.publisher.startAssistant(
                        input.carriedUnsent || freshBoundary
                          ? () =>
                              Effect.gen(function* () {
                                if (input.carriedUnsent) yield* clearPendingSteer(kv, unsentKey, currentInputIDsList)
                                if (freshBoundary) yield* kv.set(retryKey, freshBoundary)
                              })
                          : undefined,
                      )
                      yield* kv.remove(pending)
                    }),
                  ),
                )
                assistantStarted = true
                const reported = new Set<string>()
                let latestUsageUpdate: UsageSnapshot | undefined
                const getLatestUsage = () => latestUsageUpdate
                dispatched = false
                const permissionLifetime = new AbortController()
                const permissionSignal = AbortSignal.any([signal, permissionLifetime.signal])
                const steerLifetime = new AbortController()
                const steerSignal = AbortSignal.any([signal, steerLifetime.signal])
                const pendingPermissions = new Set<Promise<void>>()
                const permissionFenceWaiters = new Set<() => void>()
                const toolOwner = new Map<string, Segment>()
                let toolFrameVersion = 0
                const messageIdOwner = new Map<string, { segment: Segment; readonly rpcSeq: number }>()
                const pendingPromptRpcs = new Set<Promise<PromptResponse>>()
                const trackPromptRpc = (promise: Promise<PromptResponse>) => {
                  pendingPromptRpcs.add(promise)
                  promise.then(
                    () => pendingPromptRpcs.delete(promise),
                    () => pendingPromptRpcs.delete(promise),
                  )
                  return promise
                }
                const unclaimedSteerRpcs: number[] = []
                let steeredThisRun = false
                let steeredSinceSegmentStart = false
                let preSteerMessageId: string | undefined
                let sawPreSteerTool = false
                const unwrittenSteerIDs: SessionMessage.ID[] = []
                let orderReconcilable = true
                const steeredIDsSinceLastRollover: SessionMessage.ID[] = []
                const dispatchedSteerMessages: SessionMessage.Info[] = []
                let segmentPreSteerSnapshot: Snapshot.ID | undefined
                let rpcSeq = 1
                let acceptingSteers = peer.steer !== undefined && input.steer !== undefined
                let peerCancelled = false
                let activeSteer: Promise<void> | undefined

                let steering = false
                let steerQueued = false
                let committingToolBatch = false
                let turnSettled = false
                let settledCurrent:
                  | { readonly ok: true; readonly response: PromptResponse }
                  | { readonly ok: false; readonly error: unknown }
                  | undefined
                const turnDone = Promise.withResolvers<PromptResponse>()
                // Abort or RPC failure can settle turnDone before await turnDone.promise is reached.
                turnDone.promise.catch(() => {})

                const attachOutput = (segment: Segment) => {
                  const segmentOutput = output(
                    tools,
                    (event) => enqueue(segment.publisher.publish(event)),
                    async (request, tool, id, askSignal) => {
                      await drainWrites()
                      if (request.action === "bridge") {
                        const trusted =
                          selectedOwner.bridge?.name === request.server &&
                          selectedOwner.bridge.listed() &&
                          selectedOwner.peer.mcpServers.includes(request.server) &&
                          selectedOwner.bridge.toolNames.has(request.tool)
                        return trusted
                          ? true
                          : {
                              allowed: false,
                              denial: {
                                kind: "unknown-mcp" as const,
                                message: `Unknown or untrusted MCP tool "${request.tool}" on server "${request.server}". Only tools from the active OpenCode bridge server are allowed.`,
                              },
                            }
                      }
                      if (
                        request.action === "shell" &&
                        selectedOwner.routingOffered &&
                        selectedOwner.bridge?.toolNames.has("shell") &&
                        selectedOwner.bridge.listed() &&
                        tools.fromSubagent?.(tool) !== true
                      )
                        return {
                          allowed: false,
                          denial: {
                            kind: "routed" as const,
                            message: `native ${tool.name ?? "run_command"} was intercepted because OpenCode provides its own shell tool; use the bridged OpenCode shell tool instead.`,
                          },
                        }
                      return runEffect(
                        authorize(
                          request,
                          tool,
                          input.backend.id,
                          {
                            sessionID: input.sessionID,
                            agent: input.agent,
                            messageID: segment.assistantMessageID,
                            id: Tool.CallID.make(id),
                          },
                          input.cwd,
                        ).pipe(
                          Effect.map((allowed): AskDecision => ({ allowed })),
                          Effect.catchCause((cause) =>
                            Effect.gen(function* () {
                              if (askSignal.aborted || Cause.hasInterrupts(cause))
                                return { allowed: false } as AskDecision
                              const error = Cause.squash(cause)
                              if (error instanceof Permission.DeclinedError)
                                return { allowed: false, denial: { kind: "declined" } } as AskDecision
                              if (error instanceof Permission.CancelledError)
                                return { allowed: false, denial: { kind: "declined" } } as AskDecision
                              if (error instanceof Permission.BlockedError)
                                return {
                                  allowed: false,
                                  denial: { kind: "blocked", message: error.message },
                                } as AskDecision
                              if (error instanceof Permission.CorrectedError)
                                return {
                                  allowed: false,
                                  denial: { kind: "corrected", feedback: error.feedback },
                                } as AskDecision
                              const message = error instanceof Error ? error.message : String(error)
                              const readable = message.trim() || "Permission check failed without an error message."
                              yield* Effect.logError("ACP permission authorization failed", {
                                action: request.action,
                                tool: tool.name ?? tool.title,
                                message: readable,
                              })
                              return {
                                allowed: false,
                                denial: { kind: "error", message: readable },
                              } as AskDecision
                            }),
                          ),
                        ),
                        { signal: askSignal },
                      ).catch(async (cause) => {
                        if (askSignal.aborted) return false as AskDecision
                        const message = cause instanceof Error ? cause.message : String(cause)
                        const readable = message.trim() || "Permission check failed without an error message."
                        await runEffect(
                          Effect.logError("ACP permission authorization failed", {
                            action: request.action,
                            tool: tool.name ?? tool.title,
                            message: readable,
                          }),
                        ).catch(() => {})
                        return { allowed: false, denial: { kind: "error", message: readable } } as AskDecision
                      })
                    },
                    (id, update, toolInput, bridgeMetadata, outputText) =>
                      enqueue(
                        segment.publisher.progress(id, {
                          ...(bridgeMetadata ?? {}),
                          title: update.title ?? null,
                          acpStatus: update.status ?? null,
                          ...(outputText !== undefined ? { output: outputText } : {}),
                          ...(toolInput && Object.keys(toolInput).length > 0 ? { acpInput: toolInput } : {}),
                        }),
                      ),
                    signal,
                    {
                      noticePrefix: input.backend.noticePrefix,
                      quotaBannerCandidate: input.backend.quotaBannerCandidate,
                      cwd: input.cwd,
                      permissionSignal,
                      onPermissionRejection: (denial) => {
                        if (!permissionCancelled) {
                          permissionCancelled = true
                          void peer.cancel().catch(() => {})
                        }
                        if (denial.kind === "corrected") {
                          const feedback = denial.feedback.trim()
                          if (feedback && !permissionCorrections.includes(feedback))
                            permissionCorrections.push(feedback)
                        }
                      },
                      // Native failed tools persist only an error, never content or files; keep media out of failures.
                      fail: (id, _name, result, failure) =>
                        enqueue(segment.publisher.failTool(id, failure, result.metadata)),
                      complete: (id, name, result) => {
                        const content: ReadonlyArray<Tool.Content> =
                          result.files && result.files.length > 0
                            ? result.text
                              ? [{ type: "text", text: result.text }, ...result.files]
                              : [...result.files]
                            : [{ type: "text", text: result.text }]
                        const normalized = Option.isSome(image)
                          ? normalizeImages(image.value, content)
                          : Effect.succeed(content)
                        enqueue(
                          Effect.gen(function* () {
                            const normalizedContent = yield* normalized
                            yield* segment.publisher.toolExecution(id, name, {
                              content: normalizedContent,
                              ...(result.metadata ? { metadata: result.metadata } : {}),
                            })
                          }),
                        )
                      },
                    },
                  )
                  segment.output = segmentOutput
                  return segmentOutput
                }
                attachOutput(initialSegment)

                const hasOtherPendingPermissions = (ignore?: Promise<void>) => {
                  if (!ignore) return pendingPermissions.size > 0
                  for (const pending of pendingPermissions) {
                    if (pending !== ignore) return true
                  }
                  return false
                }

                const segmentBusy = (segment: Segment, ignorePermission?: Promise<void>) =>
                  segment.output?.hasUnsettledTools() === true ||
                  segment.activeBridgeCalls.size > 0 ||
                  hasOtherPendingPermissions(ignorePermission) ||
                  (!ignorePermission && peer.permissionPending?.() === true)

                let lockWaitAbort: AbortController | undefined
                let hookWaitAbort: AbortController | undefined
                const notifySteerWaiters = () => {
                  if (settledCurrent) {
                    lockWaitAbort?.abort()
                    hookWaitAbort?.abort()
                  }
                  for (const notify of [...permissionFenceWaiters]) notify()
                  permissionFenceWaiters.clear()
                }

                const notifyPermissionFence = () => {
                  if (pendingPermissions.size === 0 && peer.permissionPending?.() !== true) {
                    notifySteerWaiters()
                  }
                }

                const waitPermissionFence = () => {
                  if (
                    (pendingPermissions.size === 0 && peer.permissionPending?.() !== true) ||
                    readSettled() !== undefined ||
                    turnSettled ||
                    signal.aborted
                  )
                    return Promise.resolve()
                  return new Promise<void>((resolve) => {
                    const done = () => {
                      permissionFenceWaiters.delete(done)
                      signal.removeEventListener("abort", done)
                      resolve()
                    }
                    permissionFenceWaiters.add(done)
                    signal.addEventListener("abort", done, { once: true })
                    void peer.closed.then(done, done)
                    if (
                      (pendingPermissions.size === 0 && peer.permissionPending?.() !== true) ||
                      readSettled() !== undefined ||
                      turnSettled ||
                      signal.aborted
                    )
                      done()
                  })
                }

                const armSteerAttribution = (steeredIDs: readonly SessionMessage.ID[]) => {
                  for (const id of steeredIDs) {
                    steeredIDsSinceLastRollover.push(id)
                    steeredIDsSinceLastRolloverOuter.push(id)
                  }
                  if (!steeredSinceSegmentStart) {
                    steeredSinceSegmentStart = true
                    steeredSinceSegmentStartOuter = true
                    preSteerMessageId = currentSegment.lastMessageId
                    const hasActiveWork =
                      currentSegment.output?.hasUnsettledTools() === true ||
                      currentSegment.activeBridgeCalls.size > 0
                    // A completed pre-steer tool also marks this segment as tool-bearing, so a
                    // post-steer chunk or new tool rolls over instead of merging into A1.
                    sawPreSteerTool = hasActiveWork || currentSegment.output?.hasTools() === true
                    if (hasActiveWork) segmentOverlappedSteer = true
                  }
                }

                const finalizeSegment = (
                  seg: Segment,
                  boundarySnapshot: Snapshot.ID | undefined,
                  prevFiles: readonly RelativePath[] | undefined,
                  finish?: "stop" | "length" | "content-filter" | "tool-calls",
                  rawFinish?: string,
                ) =>
                  Effect.uninterruptible(
                    Effect.gen(function* () {
                      if (seg.usageFinalized) return
                      // Finalize usage synchronously BEFORE publishing Step.Ended/Step.Failed so any RPC
                      // settling during terminal listeners routes cleanly to UsageRecorded.
                      const segUsage = seg.rpcUsage
                      seg.rpcUsage = undefined
                      seg.usageFinalized = true
                      seg.deferredClose = undefined
                      const resolvedFinish = finish ?? (seg.refused ? "content-filter" : "stop")
                      const resolvedRawFinish = rawFinish ?? (seg.refused ? "refusal" : "end_turn")
                      const segHasPendingRpc = seg.outstandingRpcs.size > 0
                      const useOccupancyFallback =
                        seg === initialRpcSegment && !segHasPendingRpc && !segUsage && seg.usageUpdate != null
                      const segTokens = segUsage
                        ? contextTokens(segUsage, seg.usageUpdate)
                        : useOccupancyFallback
                          ? contextTokens(undefined, seg.usageUpdate)
                          : { input: 0, output: 0, reasoning: 0, cache: { read: 0, write: 0 } }
                      const segCost = usageCost(segUsage, input.modelCost, seg.usageUpdate)
                      const segRanges = publishedRetryRanges(seg)
                      const segUnverifiedStart = seg === initialSegment && retryStartUnverified
                      const segNative = {
                        acpBackend: input.backend.id,
                        usageReported: segUsage != null || useOccupancyFallback,
                        ...(seg.lastMessageId === undefined ? {} : { acpMessageId: seg.lastMessageId }),
                        ...(segRanges.length > 0 ? { acpFileRanges: segRanges } : {}),
                        ...(seg === initialSegment && lateRefreshedStart !== undefined
                          ? { acpStartSnapshot: lateRefreshedStart }
                          : {}),
                        ...(segUnverifiedStart ? { acpStartSnapshotUnverified: true } : {}),
                        ...(seg.ambiguousRunStartMessageID
                          ? {
                              acpFileBoundary: {
                                ambiguous: true as const,
                                runStartMessageID: seg.ambiguousRunStartMessageID,
                              },
                            }
                          : {}),
                      }
                      const publishSegRefusal = () =>
                        Effect.gen(function* () {
                          seg.refused = true
                          seg.provisionalTerminal = false
                          const error = contentFilterError(`${input.backend.name} refused the response`, undefined)
                          yield* seg.publisher.failAssistant(error)
                          yield* bus.publish(
                            SessionEvent.Step.Failed,
                            {
                              sessionID: input.sessionID,
                              assistantMessageID: seg.assistantMessageID,
                              error,
                              finish: "content-filter",
                              rawFinish: rawFinish ?? "refusal",
                              native: segNative,
                              cost: segCost,
                              tokens: segTokens,
                              snapshot: boundarySnapshot,
                              files: prevFiles,
                            },
                            {
                              commit: () =>
                                Effect.sync(() => {
                                  seg.terminalPublished = true
                                }),
                            },
                          )
                        })
                      if (resolvedFinish === "content-filter") {
                        yield* publishSegRefusal()
                      } else {
                        const endedOrRefused = yield* bus
                          .publish(
                            SessionEvent.Step.Ended,
                            {
                              sessionID: input.sessionID,
                              assistantMessageID: seg.assistantMessageID,
                              finish: resolvedFinish,
                              rawFinish: resolvedRawFinish,
                              native: segNative,
                              cost: segCost,
                              tokens: segTokens,
                              snapshot: boundarySnapshot,
                              files: prevFiles,
                            },
                            {
                              commit: () =>
                                Effect.gen(function* () {
                                  if (seg.refused) return yield* new LateRefusalDuringEnd()
                                  seg.terminalPublished = true
                                  if (seg.outstandingRpcs.size > 0) seg.provisionalTerminal = true
                                }),
                            },
                          )
                          .pipe(
                            Effect.as("ended" as const),
                            Effect.catchTag("SessionAcpTurn.LateRefusalDuringEnd", () => Effect.succeed("refused" as const)),
                          )
                        if (endedOrRefused === "refused") {
                          yield* publishSegRefusal()
                        }
                      }
                      seg.ended = true
                      const recordedSeg = (yield* store.message(seg.assistantMessageID))?.message
                      if (recordedSeg) seg.finalHash = fingerprint([recordedSeg])
                    }),
                  )

                const rollover = async (
                  finish?: "stop" | "length" | "content-filter",
                  rawFinish?: string,
                  snapshotOverride?: Snapshot.ID,
                  arrivedUnwrittenIDs: readonly SessionMessage.ID[] = [],
                  arrivedWrittenSeqs?: ReadonlySet<number>,
                ) => {
                  const prev = currentSegment
                  const activeUnwrittenIDs =
                    arrivedUnwrittenIDs.length > 0 ? arrivedUnwrittenIDs : [...unwrittenSteerIDs]
                  if (activeUnwrittenIDs.length > 0) orderReconcilable = false
                  // A pre-steer tool finishing after the steer does not make the rollover boundary unsafe:
                  // its files complete before this boundary. Only post-steer work accepted before rollover
                  // makes the old and new turns' files inseparable.
                  const ambiguousBoundary = segmentOverlappedSteer && steerBoundaryDirty
                  const nextRunStartID: SessionMessage.ID | undefined = ambiguousBoundary
                    ? initialAssistantMessageID
                    : activeUnwrittenIDs[0]
                  const boundaryOverride = ambiguousBoundary ? undefined : (snapshotOverride ?? segmentPreSteerSnapshot)
                  segmentPreSteerSnapshot = undefined
                  segmentOverlappedSteer = false
                  steerBoundaryDirty = false
                  prev.output?.end()
                  await drainWrites()
                  const clearDispatchingIDs = [...steeredIDsSinceLastRollover]
                  const nextSegment = await runEffect(
                    Effect.uninterruptible(
                      Effect.gen(function* () {
                        yield* prev.publisher.flush()
                        if (prev.produced) yield* prev.publisher.streamed()
                        const boundarySnapshot = boundaryOverride ?? (yield* snapshots.capture())
                        const nextStartSnapshot = ambiguousBoundary ? initialSegment.startSnapshot : boundarySnapshot
                        const prevFiles = yield* snapshotDiff(prev.startSnapshot, boundarySnapshot)
                        // prev owns only its own originating RPC(s); steered RPCs stay unclaimed until
                        // claimed by their incoming segment so held steers never bill A1.
                        const prevHasPendingRpc = prev.outstandingRpcs.size > 0
                        if (prevHasPendingRpc) {
                          // Keep prev's terminal open until its own RPC settles so late P1 usage or
                          // refusal lands directly on prev (A1) without poisoning A2 or double-counting.
                          prev.deferredClose = { boundarySnapshot, prevFiles, finish, rawFinish }
                          prev.ended = true
                        } else {
                          yield* finalizeSegment(prev, boundarySnapshot, prevFiles, finish, rawFinish)
                        }
                        const nextID = SessionMessage.ID.create()
                        const nextStarted = yield* Clock.currentTimeMillis
                        const prevDeferredSnap =
                          prevHasPendingRpc && boundarySnapshot
                            ? {
                                $acpPrevSnapshot: {
                                  assistantMessageID: prev.assistantMessageID,
                                  end: boundarySnapshot,
                                  ...(prevFiles !== undefined ? { files: [...prevFiles] } : {}),
                                },
                              }
                            : undefined
                        const nextMetadata =
                          nextRunStartID || prevDeferredSnap
                            ? {
                                ...(nextRunStartID
                                  ? {
                                      acpFileBoundary: {
                                        ambiguous: true as const,
                                        runStartMessageID: nextRunStartID,
                                      },
                                    }
                                  : {}),
                                ...prevDeferredSnap,
                              }
                            : undefined
                        const created: Segment = {
                          assistantMessageID: nextID,
                          started: nextStarted,
                          startSnapshot: nextStartSnapshot,
                          originRpcSeq: rpcSeq,
                          publisher: makePublisher(nextID, nextStarted, nextStartSnapshot, nextMetadata),
                          activeBridgeCalls: new Set(),
                          outstandingRpcs: new Set(),
                          activityVersion: 0,
                          produced: false,
                          hadBridgeTool: false,
                          ended: false,
                          usageFinalized: false,
                          terminalPublished: false,
                          provisionalTerminal: false,
                          refused: false,
                          hasLateOutput: false,
                          ambiguousRunStartMessageID: nextRunStartID,
                        }
                        // Claim only steered RPCs that were ALREADY written when the triggering frame
                        // arrived (not RPCs whose write callback fired while rollover awaited async work).
                        const remainingUnclaimed: number[] = []
                        let firstClaimedSeq: number | undefined
                        for (const seq of unclaimedSteerRpcs) {
                          const claimed = rpcRecords.get(seq)
                          const wasWrittenAtArrival = arrivedWrittenSeqs
                            ? arrivedWrittenSeqs.has(seq)
                            : claimed?.written === true
                          if (!claimed || !wasWrittenAtArrival) {
                            remainingUnclaimed.push(seq)
                            continue
                          }
                          if (firstClaimedSeq === undefined) firstClaimedSeq = seq
                          claimed.owner = created
                          if (!claimed.settled) created.outstandingRpcs.add(seq)
                          if (claimed.usage) {
                            created.rpcUsage = addUsage(created.rpcUsage, claimed.usage)
                            claimed.usage = undefined
                          }
                          if (claimed.refused) created.refused = true
                        }
                        if (firstClaimedSeq !== undefined) created.originRpcSeq = firstClaimedSeq
                        unclaimedSteerRpcs.length = 0
                        unclaimedSteerRpcs.push(...remainingUnclaimed)
                        expectedEntries.push({ id: nextID, segment: created })
                        yield* created.publisher.startAssistant(
                          clearDispatchingIDs.length > 0
                            ? () => clearDispatchingSteer(kv, unsentKey, clearDispatchingIDs)
                            : undefined,
                        )
                        return created
                      }),
                    ),
                  )
                  attachOutput(nextSegment)
                  openSegments.push(nextSegment)
                  currentSegment = nextSegment
                  steeredSinceSegmentStart = false
                  steeredSinceSegmentStartOuter = false
                  preSteerMessageId = undefined
                  sawPreSteerTool = false
                  steeredIDsSinceLastRollover.length = 0
                  steeredIDsSinceLastRolloverOuter.length = 0
                }

                const splitToolBatch = async (
                  arrivedUnwrittenIDs: readonly SessionMessage.ID[],
                  arrivedToolFrameVersion: number,
                ) => {
                  const prev = currentSegment
                  const hasPendingSteer = () =>
                    steeredSinceSegmentStart ||
                    segmentOverlappedSteer ||
                    unsentSteer !== undefined ||
                    arrivedUnwrittenIDs.length > 0 ||
                    unwrittenSteerIDs.length > 0 ||
                    unclaimedSteerRpcs.length > 0
                  if (hasPendingSteer()) return
                  await drainWrites()
                  if (signal.aborted || hasPendingSteer()) return
                  const boundarySnapshot = await runEffect(snapshots.capture())
                  // The peer may start another tool before its queued frame is applied. If a frame
                  // crossed this capture, keep its tool and file changes together in the old segment.
                  if (
                    signal.aborted ||
                    hasPendingSteer() ||
                    (prev.startSnapshot !== undefined && boundarySnapshot === undefined) ||
                    (boundarySnapshot !== undefined && toolFrameVersion !== arrivedToolFrameVersion)
                  )
                    return
                  const prevFiles = await runEffect(snapshotDiff(prev.startSnapshot, boundarySnapshot))
                  if (signal.aborted || steering || hasPendingSteer() || segmentBusy(prev)) return
                  // Once output is closed, defer new steer promotion until both steps are committed.
                  committingToolBatch = true
                  await runEffect(
                    Effect.uninterruptible(
                      Effect.gen(function* () {
                        prev.output?.end()
                        yield* Effect.promise(drainWrites)
                        yield* prev.publisher.flush()
                        if (prev.produced) yield* prev.publisher.streamed()
                        const nextID = SessionMessage.ID.create()
                        const nextStarted = yield* Clock.currentTimeMillis
                        const nextMetadata = prev.ambiguousRunStartMessageID
                          ? {
                              acpFileBoundary: {
                                ambiguous: true as const,
                                runStartMessageID: prev.ambiguousRunStartMessageID,
                              },
                            }
                          : undefined
                        const created: Segment = {
                          assistantMessageID: nextID,
                          started: nextStarted,
                          startSnapshot: boundarySnapshot,
                          originRpcSeq: prev.originRpcSeq,
                          publisher: makePublisher(nextID, nextStarted, boundarySnapshot, nextMetadata),
                          activeBridgeCalls: new Set(),
                          outstandingRpcs: new Set(),
                          activityVersion: 0,
                          produced: false,
                          hadBridgeTool: false,
                          ended: false,
                          usageFinalized: false,
                          terminalPublished: false,
                          provisionalTerminal: false,
                          refused: prev.refused,
                          hasLateOutput: false,
                          usageUpdate: prev.usageUpdate,
                          rpcUsage: prev.rpcUsage,
                          ambiguousRunStartMessageID: prev.ambiguousRunStartMessageID,
                        }
                        // Move in-flight RPC ownership, usage, and occupancy-fallback eligibility to the
                        // new segment so the closed tool-calls segment never double-counts or loses usage.
                        for (const seq of prev.outstandingRpcs) {
                          const record = rpcRecords.get(seq)
                          if (record) record.owner = created
                          created.outstandingRpcs.add(seq)
                        }
                        prev.outstandingRpcs.clear()
                        prev.rpcUsage = undefined
                        prev.refused = false
                        if (initialRpcSegment === prev) initialRpcSegment = created
                        prev.usageFinalized = true
                        prev.deferredClose = undefined
                        const prevNative = {
                          acpBackend: input.backend.id,
                          usageReported: false,
                          ...(prev.lastMessageId === undefined ? {} : { acpMessageId: prev.lastMessageId }),
                          ...(prev.ambiguousRunStartMessageID
                            ? {
                                acpFileBoundary: {
                                  ambiguous: true as const,
                                  runStartMessageID: prev.ambiguousRunStartMessageID,
                                },
                              }
                            : {}),
                        }
                        const zeroTokens = { input: 0, output: 0, reasoning: 0, cache: { read: 0, write: 0 } }
                        // Publish prev Step.Ended and next Step.Started in one atomic transaction so a
                        // hard crash can never leave prev completed without an open successor for recovery.
                        yield* bus.publishAll([
                          [
                            SessionEvent.Step.Ended,
                            {
                              sessionID: input.sessionID,
                              assistantMessageID: prev.assistantMessageID,
                              finish: "tool-calls" as const,
                              rawFinish: "tool_calls",
                              native: prevNative,
                              cost: Money.USD.zero,
                              tokens: zeroTokens,
                              snapshot: boundarySnapshot,
                              files: prevFiles,
                            },
                            {
                              commit: () =>
                                Effect.sync(() => {
                                  prev.terminalPublished = true
                                }),
                            },
                          ],
                          [
                            SessionEvent.Step.Started,
                            {
                              sessionID: input.sessionID,
                              agent: input.agent,
                              model: input.model,
                              assistantMessageID: nextID,
                              snapshot: boundarySnapshot,
                              started: nextStarted,
                            },
                            {
                              metadata: { acpBackend: input.backend.id, ...nextMetadata },
                              commit: () =>
                                Effect.sync(() => {
                                  created.publisher.markStarted()
                                }),
                            },
                          ],
                        ])
                        prev.ended = true
                        const recordedSeg = (yield* store.message(prev.assistantMessageID))?.message
                        if (recordedSeg) prev.finalHash = fingerprint([recordedSeg])
                        expectedEntries.push({ id: nextID, segment: created })
                        attachOutput(created)
                        openSegments.push(created)
                        currentSegment = created
                      }),
                    ),
                  ).finally(() => {
                    committingToolBatch = false
                    if (steerQueued) scheduleSteer()
                  })
                }

                const hasMeaningfulChunkText = (update: SessionUpdate) =>
                  (update.sessionUpdate === "agent_message_chunk" || update.sessionUpdate === "agent_thought_chunk") &&
                  update.content.type === "text" &&
                  update.content.text.length > 0

                const hasVisibleMessageText = (update: SessionUpdate) =>
                  update.sessionUpdate === "agent_message_chunk" &&
                  update.content.type === "text" &&
                  update.content.text.trim().length > 0

                const shouldSplitAfterTools = (update: SessionUpdate) => {
                  if (!toolBatchSplitEnabled || steeredSinceSegmentStart || segmentBusy(currentSegment)) return false
                  if (currentSegment.output?.hasTools() !== true && !currentSegment.hadBridgeTool) return false
                  if (!hasVisibleMessageText(update)) return false
                  const msgId = updateMessageId(update)
                  if (msgId) {
                    const pinned = messageIdOwner.get(msgId)
                    if (pinned?.segment.ended && pinned.rpcSeq !== currentSegment.originRpcSeq) return false
                  }
                  return true
                }

                const shouldRolloverForUpdate = (update: SessionUpdate) => {
                  if (!steeredSinceSegmentStart || segmentBusy(currentSegment)) return false
                  if (update.sessionUpdate === "tool_call" || update.sessionUpdate === "tool_call_update") {
                    if (toolOwner.has(update.toolCallId)) return false
                    return update.sessionUpdate === "tool_call" && sawPreSteerTool
                  }
                  if (!hasMeaningfulChunkText(update)) return false
                  const msgId = updateMessageId(update)
                  if (!msgId) return false
                  // Never split chunks sharing an already-observed messageId across segments.
                  if (messageIdOwner.has(msgId)) return false
                  if (preSteerMessageId !== undefined) return msgId !== preSteerMessageId
                  if (sawPreSteerTool) return true
                  // First non-empty tagged chunk seen after an early steer still belongs to the pre-steer step.
                  preSteerMessageId = msgId
                  return false
                }

                let eventChain = Promise.resolve()
                const runSerialized = <T>(fn: () => Promise<T> | T): Promise<T> => {
                  const next = eventChain.then(fn, fn)
                  eventChain = next.then(
                    () => {},
                    () => {},
                  )
                  return next
                }

                const snapshotWrittenUnclaimed = () =>
                  new Set(unclaimedSteerRpcs.filter((seq) => rpcRecords.get(seq)?.written === true))

                const applyUpdate = async (
                  update: SessionUpdate,
                  arrivedUnwrittenIDs: readonly SessionMessage.ID[],
                  arrivedWrittenSeqs: ReadonlySet<number>,
                  arrivedToolFrameVersion: number,
                ) => {
                  if (signal.aborted) return
                  const kind = update.sessionUpdate
                  if (
                    steeredSinceSegmentStart &&
                    kind !== "usage_update" &&
                    segmentBusy(currentSegment) &&
                    (kind === "agent_message_chunk" || kind === "agent_thought_chunk") &&
                    hasMeaningfulChunkText(update)
                  ) {
                    const msgId = updateMessageId(update)
                    if (msgId === undefined || preSteerMessageId === undefined || msgId !== preSteerMessageId)
                      steerBoundaryDirty = true
                  }
                  if (kind === "usage_update") {
                    // ACP attaches no model or request to usage_update, so a setup or resume
                    // notification that trails the prompt write cannot be told apart from this
                    // turn's own occupancy. Accept one only once the agent produced this turn.
                    if (!dispatched || !openSegments.some((segment) => segment.produced)) return
                    const snapshot = { used: update.used, size: update.size }
                    latestUsageUpdate = snapshot
                    if (currentSegment.produced) currentSegment.usageUpdate = snapshot
                    return
                  }
                  if (shouldRolloverForUpdate(update))
                    await rollover(undefined, undefined, undefined, arrivedUnwrittenIDs, arrivedWrittenSeqs)
                  else if (shouldSplitAfterTools(update))
                    await splitToolBatch(arrivedUnwrittenIDs, arrivedToolFrameVersion)
                  if (signal.aborted) return
                  let target = currentSegment
                  if (kind === "tool_call" || kind === "tool_call_update") {
                    const existing = toolOwner.get(update.toolCallId)
                    if (
                      existing === undefined &&
                      steeredSinceSegmentStart &&
                      segmentBusy(currentSegment) &&
                      kind === "tool_call"
                    )
                      steerBoundaryDirty = true
                    if (existing) target = existing
                    else toolOwner.set(update.toolCallId, target)
                    const unsettled = update.status !== "completed" && update.status !== "failed"
                    if (steeredSinceSegmentStart && target === currentSegment && unsettled) {
                      sawPreSteerTool = true
                      segmentOverlappedSteer = true
                      // A pre-steer tool that starts after the snapshot was captured can write
                      // before rollover; use the rollover boundary after it settles instead.
                      segmentPreSteerSnapshot = undefined
                    }
                  }
                  const msgId = updateMessageId(update)
                  if (msgId && hasMeaningfulChunkText(update)) {
                    const pinned = messageIdOwner.get(msgId)
                    if (pinned) {
                      if (pinned.segment.ended) {
                        if (pinned.rpcSeq === currentSegment.originRpcSeq && !steeredSinceSegmentStart) {
                          pinned.segment = target
                        } else {
                          // A late chunk bearing an already-closed segment's messageId from a prior RPC
                          // cannot be reconciled for cursor reuse; retain it once on its original owner
                          // without assigning it to the new segment.
                          orderReconcilable = false
                          pinned.segment.hasLateOutput = true
                          pinned.segment.output?.update(update)
                          return
                        }
                      } else {
                        target = pinned.segment
                      }
                    } else {
                      messageIdOwner.set(msgId, { segment: target, rpcSeq: target.originRpcSeq })
                    }
                    target.lastMessageId = msgId
                  }
                  if (dispatched && turnOutput.has(kind)) target.produced = true
                  target.activityVersion += 1
                  if (
                    trace &&
                    !reported.has(kind) &&
                    (kind === "agent_message_chunk" ||
                      kind === "agent_thought_chunk" ||
                      kind === "tool_call" ||
                      kind === "tool_call_update")
                  ) {
                    reported.add(kind)
                    trace("peer.update", { kind })
                  }
                  target.output?.update(update)
                }

                selectedOwner.client.sessionUpdate = ({ sessionId, update }) => {
                  if (sessionId !== peer.sessionId) return
                  if (update.sessionUpdate === "tool_call" || update.sessionUpdate === "tool_call_update")
                    toolFrameVersion++
                  // Decide ordering and RPC ownership from frame arrival, not deferred eventChain/projection speed.
                  const arrivedUnwrittenIDs = [...unwrittenSteerIDs]
                  const arrivedWrittenSeqs = snapshotWrittenUnclaimed()
                  const arrivedToolFrameVersion = toolFrameVersion
                  void runSerialized(() =>
                    applyUpdate(update, arrivedUnwrittenIDs, arrivedWrittenSeqs, arrivedToolFrameVersion),
                  ).catch((cause) => writes.enqueue(() => Promise.reject(cause)))
                }

                let scheduleSteer = () => {}
                selectedOwner.client.requestPermission = (request) => {
                  if (request.sessionId !== peer.sessionId || permissionCancelled) return cancelled()
                  const arrivedUnwrittenIDs = [...unwrittenSteerIDs]
                  const arrivedWrittenSeqs = snapshotWrittenUnclaimed()
                  let resolvePending!: () => void
                  const marker = new Promise<void>((resolve) => {
                    resolvePending = resolve
                  })
                  pendingPermissions.add(marker)
                  return (async () => {
                    try {
                      // Serialize only segment ownership assignment on eventChain, never the human approval wait,
                      // so concurrent tool_call_update frames can still validate and cancel stale permissions.
                      const target = await runSerialized(async () => {
                        if (signal.aborted || permissionSignal.aborted) return undefined
                        let owner = toolOwner.get(request.toolCall.toolCallId)
                        if (!owner) {
                          if (
                            steeredSinceSegmentStart &&
                            sawPreSteerTool &&
                            !segmentBusy(currentSegment, marker)
                          ) {
                            await rollover(undefined, undefined, undefined, arrivedUnwrittenIDs, arrivedWrittenSeqs)
                          }
                          owner = currentSegment
                          toolOwner.set(request.toolCall.toolCallId, owner)
                        }
                        if (dispatched) owner.produced = true
                        owner.activityVersion += 1
                        if (trace && !reported.has("permission")) {
                          reported.add("permission")
                          trace("peer.permission")
                        }
                        return owner
                      })
                      if (!target || signal.aborted || permissionSignal.aborted) return cancelled()
                      return await target.output!.permission(request)
                    } finally {
                      pendingPermissions.delete(marker)
                      resolvePending()
                      notifyPermissionFence()
                      if (!peer.onPermissionDrained && pendingPermissions.size === 0) scheduleSteer()
                    }
                  })()
                }
                selectedOwner.client.createElicitation = async (
                  request: CreateElicitationRequest,
                ): Promise<CreateElicitationResponse> => {
                  const requestSession = "sessionId" in request ? request.sessionId : undefined
                  if (requestSession !== peer.sessionId) return { action: "cancel" }
                  if (!SessionAcpElicitation.isFormRequest(request)) return { action: "decline" }
                  const mapped = SessionAcpElicitation.formFields(request.requestedSchema)
                  if (!mapped.ok) return { action: "decline" }
                  if (mapped.fields.length === 0) return { action: "accept", content: {} }
                  const forms = Option.getOrUndefined(formsService)
                  if (!forms) return { action: "decline" }
                  if (permissionSignal.aborted || signal.aborted || turnSettled) return { action: "cancel" }
                  let resolvePending!: () => void
                  const marker = new Promise<void>((resolve) => {
                    resolvePending = resolve
                  })
                  pendingPermissions.add(marker)
                  try {
                    const form = SessionAcpElicitation.formRequest(request, input.sessionID, mapped.fields)
                    const state = await runEffect(
                      forms.ask(form).pipe(Effect.raceFirst(waitForAbort(permissionSignal))),
                      { signal: permissionSignal },
                    ).catch(() => undefined)
                    if (!state) return { action: "cancel" }
                    return SessionAcpElicitation.responseFor(state, mapped.fields)
                  } finally {
                    pendingPermissions.delete(marker)
                    resolvePending()
                    notifyPermissionFence()
                    if (!peer.onPermissionDrained && pendingPermissions.size === 0) scheduleSteer()
                  }
                }
                const stopPermissionFence = peer.onPermissionDrained?.(() => {
                  notifyPermissionFence()
                  scheduleSteer()
                })
                const stopListening = cancelOnAbort(peer, signal)
                if (selectedOwner.bridge && bridgeSelection) {
                  const bridge = selectedOwner.bridge
                  selectedOwner.bridge.bind({
                    signal,
                    execute: async (name, args, callSignal) => {
                      const arrivedUnwrittenIDs = [...unwrittenSteerIDs]
                      const arrivedWrittenSeqs = snapshotWrittenUnclaimed()
                      const { owner, claimed, callID } = await runSerialized(async () => {
                        let matchedOwner: Segment | undefined
                        let matchedClaim: string | undefined
                        for (const segment of openSegments) {
                          if (segment.ended) continue
                          const match = segment.output?.claimBridge(bridge.name, name, args)
                          if (match) {
                            matchedOwner = segment
                            matchedClaim = match
                            break
                          }
                        }
                        if (!matchedOwner) {
                          if (steeredSinceSegmentStart && sawPreSteerTool && !segmentBusy(currentSegment)) {
                            await rollover(undefined, undefined, undefined, arrivedUnwrittenIDs, arrivedWrittenSeqs)
                          }
                          matchedOwner = currentSegment
                        }
                        const id = Tool.CallID.make(matchedClaim ?? `acp_bridge_${crypto.randomUUID()}`)
                        const busyBeforeBridge = segmentBusy(matchedOwner)
                        matchedOwner.activeBridgeCalls.add(id)
                        matchedOwner.hadBridgeTool = true
                        if (steeredSinceSegmentStart && matchedOwner === currentSegment) {
                          if (busyBeforeBridge) steerBoundaryDirty = true
                          sawPreSteerTool = true
                          segmentOverlappedSteer = true
                        }
                        if (dispatched) matchedOwner.produced = true
                        matchedOwner.activityVersion += 1
                        return { owner: matchedOwner, claimed: matchedClaim, callID: id }
                      })
                      trace?.("bridge.execute", {
                        tool: name,
                        bridge: bridge.name,
                        listedBeforeCall: bridge.listed(),
                      })
                      try {
                        const outcome = await runEffect(
                          bridgeSelection.snapshot
                            .execute({
                              sessionID: input.sessionID,
                              agent: input.agent,
                              messageID: owner.assistantMessageID,
                              bridged: true,
                              call: {
                                type: "tool-call",
                                id: callID,
                                name,
                                input: args,
                              },
                              definitions: bridgeSelection.byName,
                              progress: claimed
                                ? (metadata) =>
                                    Effect.sync(() => {
                                      if (!callSignal.aborted && !owner.ended) owner.output?.bridgeProgress(claimed, metadata)
                                    })
                                : undefined,
                            })
                            .pipe(
                              Effect.flatMap((outcome) =>
                                Option.isSome(toolOutput) ? toolOutput.value.truncate(outcome) : Effect.succeed(outcome),
                              ),
                            ),
                          { signal: callSignal },
                        )
                        if (claimed)
                          owner.output?.bridgeResult(
                            claimed,
                            bridgeResultMetadata(outcome.metadata, outcome.content),
                          )
                        return outcome
                      } catch (error) {
                        if (claimed) owner.output?.bridgeResult(claimed, { error: AcpToolBridge.toolCallErrorMessage(error) })
                        throw error
                      } finally {
                        owner.activeBridgeCalls.delete(callID)
                      }
                    },
                  })
                }

                const finishTurn = (outcome: NonNullable<typeof settledCurrent>) => {
                  if (turnSettled) return
                  turnSettled = true
                  acceptingSteers = false
                  steerLifetime.abort()
                  notifySteerWaiters()
                  if (outcome.ok) turnDone.resolve(outcome.response)
                  else turnDone.reject(outcome.error)
                }

                const watchRpc = (seq: number, promise: Promise<PromptResponse>) => {
                  promise.then(
                    (response) => {
                      const record = rpcRecords.get(seq)
                      if (record) record.settled = true
                      const owner = record?.owner
                      owner?.outstandingRpcs.delete(seq)
                      if (seq !== rpcSeq) {
                        if (owner) {
                          if (response.usage) {
                            if (!owner.usageFinalized && !failureUsageFinalized) {
                              owner.rpcUsage = addUsage(owner.rpcUsage, response.usage)
                            } else {
                              // Late RPC usage delta arriving during or after its segment's Step.Ended is
                              // recorded as run-wide session usage rather than misattributed or dropped.
                              enqueue(
                                bus.publish(SessionEvent.UsageRecorded, {
                                  sessionID: input.sessionID,
                                  source: "generate",
                                  cost: usageCost(response.usage, input.modelCost, owner.usageUpdate),
                                  tokens: contextTokens(response.usage, owner.usageUpdate),
                                }),
                              )
                            }
                          }
                          if (response.stopReason === "refusal") {
                            orderReconcilable = false
                            invalidateSession(selectedOwner.targetKey)
                            selectedOwner.retireAfterTurn = true
                            if (!owner.terminalPublished) {
                              owner.refused = true
                            } else if (owner.provisionalTerminal && !owner.refused) {
                              owner.refused = true
                              owner.provisionalTerminal = false
                              const error = contentFilterError(`${input.backend.name} refused the response`, undefined)
                              enqueue(
                                Effect.gen(function* () {
                                  yield* bus.publish(
                                    SessionEvent.Step.Failed,
                                    {
                                      sessionID: input.sessionID,
                                      assistantMessageID: owner.assistantMessageID,
                                      error,
                                      finish: "content-filter",
                                      rawFinish: "refusal",
                                      native: { acpBackend: input.backend.id, acpLateRefusal: true },
                                    },
                                    {
                                      commit: () =>
                                        Effect.gen(function* () {
                                          const currentMapping = Schema.decodeUnknownOption(Mapping)(yield* kv.get(key))
                                          if (
                                            Option.isSome(currentMapping) &&
                                            (currentMapping.value.targetKey !== undefined
                                              ? currentMapping.value.targetKey === selectedOwner.targetKey
                                              : currentMapping.value.sessionId === peer.sessionId &&
                                                (currentMapping.value.accountKey ?? undefined) === input.account?.key)
                                          ) {
                                            yield* kv.set(key, { sessionId: "", cursor: "" })
                                          }
                                        }),
                                    },
                                  )
                                  if (selectedOwner.activeTurns === 0) {
                                    yield* Effect.promise(() => remove(input.sessionID, selectedOwner))
                                  }
                                }),
                              )
                            }
                          } else if (
                            response.stopReason === "cancelled" &&
                            !signal.aborted &&
                            !permissionCancelled
                          ) {
                            peerCancelled = true
                            finishTurn({ ok: false, error: new AgentCancelledError() })
                          }
                          if (owner.deferredClose && owner.outstandingRpcs.size === 0 && !owner.usageFinalized) {
                            const deferred = owner.deferredClose
                            enqueue(
                              finalizeSegment(
                                owner,
                                deferred.boundarySnapshot,
                                deferred.prevFiles,
                                deferred.finish,
                                deferred.rawFinish,
                              ),
                            )
                          }
                        } else if (record) {
                          // Steered RPC settled before its segment rolled over: keep usage and refusal on
                          // the RPC record so its incoming segment (never A1) inherits them.
                          if (response.usage) {
                            if (failureUsageFinalized) {
                              enqueue(
                                bus.publish(SessionEvent.UsageRecorded, {
                                  sessionID: input.sessionID,
                                  source: "generate",
                                  cost: usageCost(response.usage, input.modelCost, currentSegment.usageUpdate),
                                  tokens: contextTokens(response.usage, currentSegment.usageUpdate),
                                }),
                              )
                            } else {
                              record.usage = addUsage(record.usage, response.usage)
                            }
                          }
                          if (response.stopReason === "refusal") {
                            record.refused = true
                            orderReconcilable = false
                            invalidateSession(selectedOwner.targetKey)
                            selectedOwner.retireAfterTurn = true
                          } else if (
                            response.stopReason === "cancelled" &&
                            !signal.aborted &&
                            !permissionCancelled
                          ) {
                            peerCancelled = true
                            finishTurn({ ok: false, error: new AgentCancelledError() })
                          }
                        }
                        return
                      }
                      if (turnSettled) {
                        if (response.usage) {
                          if (failureUsageFinalized) {
                            enqueue(
                              bus.publish(SessionEvent.UsageRecorded, {
                                sessionID: input.sessionID,
                                source: "generate",
                                cost: usageCost(response.usage, input.modelCost, currentSegment.usageUpdate),
                                tokens: contextTokens(response.usage, currentSegment.usageUpdate),
                              }),
                            )
                          } else {
                            recoveredPrimaryUsage = addUsage(recoveredPrimaryUsage, response.usage)
                          }
                        }
                        return
                      }
                      if (steering) {
                        settledCurrent = { ok: true, response }
                        notifySteerWaiters()
                        return
                      }
                      finishTurn({ ok: true, response })
                    },
                    (error) => {
                      const record = rpcRecords.get(seq)
                      if (record) record.settled = true
                      record?.owner?.outstandingRpcs.delete(seq)
                      if (seq !== rpcSeq) {
                        finishTurn({ ok: false, error })
                        return
                      }
                      if (steering) {
                        settledCurrent = { ok: false, error }
                        notifySteerWaiters()
                        return
                      }
                      finishTurn({ ok: false, error })
                    },
                  )
                }

                const readSettled = (): typeof settledCurrent => settledCurrent
                const releaseSteering = () => {
                  steering = false
                  const pending = readSettled()
                  if (pending) {
                    settledCurrent = undefined
                    finishTurn(pending)
                    return true
                  }
                  return false
                }
                const canDispatchSteer = () =>
                  acceptingSteers &&
                  !turnSettled &&
                  !signal.aborted &&
                  dispatched &&
                        peer.permissionPending?.() !== true &&
                  readSettled() === undefined

                const runSteer = async () => {
                  if (steering) {
                    steerQueued = true
                    return
                  }
                  while (canDispatchSteer() && peer.steer && input.steer) {
                    steerQueued = false
                    steering = true
                    const batchUnwrittenIDs: SessionMessage.ID[] = []
                    const trackUnwritten = (id: SessionMessage.ID) => {
                      if (!batchUnwrittenIDs.includes(id)) {
                        batchUnwrittenIDs.push(id)
                        unwrittenSteerIDs.push(id)
                      }
                    }
                    const releaseUnwritten = () => {
                      if (batchUnwrittenIDs.length === 0) return
                      for (const id of batchUnwrittenIDs) {
                        const idx = unwrittenSteerIDs.indexOf(id)
                        if (idx >= 0) unwrittenSteerIDs.splice(idx, 1)
                      }
                      batchUnwrittenIDs.length = 0
                    }
                    try {
                      const steered = await runEffect(
                        input.steer(getLatestUsage, canDispatchSteer, (id) => trackUnwritten(id)),
                        { signal: steerSignal },
                      ).catch(() => undefined)
                      if (!steered || steered.length === 0) {
                        releaseUnwritten()
                        if (releaseSteering()) return
                        if (steerQueued) continue
                        return
                      }
                      // Re-evaluate plugin context hooks for the steered batch. If hooks alter the
                      // bridged tool set, defer to the next full turn because an active peer cannot
                      // safely swap its MCP bridge mid-turn.
                      let steerSendContext: string | undefined
                      let nextSteerContextHash = activeContextHash
                      if (Option.isSome(pluginHooks)) {
                        const attemptHookAbort = new AbortController()
                        hookWaitAbort = attemptHookAbort
                        if (readSettled() !== undefined) attemptHookAbort.abort()
                        const hookSignal = AbortSignal.any([steerSignal, attemptHookAbort.signal])
                        let evaluated:
                          | {
                              readonly selection: AcpToolBridge.Selection | undefined
                              readonly contextInstructions: string | undefined
                            }
                          | undefined
                        try {
                          evaluated = await runEffect(
                            evaluateContext([
                              ...effectivePrior,
                              ...input.current,
                              ...dispatchedSteerMessages,
                              ...steered,
                            ]),
                            { signal: hookSignal },
                          ).catch(() => undefined)
                        } finally {
                          if (hookWaitAbort === attemptHookAbort) hookWaitAbort = undefined
                        }
                        const outcomeAfterHook = readSettled()
                        if (signal.aborted || turnSettled || outcomeAfterHook) {
                          releaseUnwritten()
                          unsentSteer = steered
                          steering = false
                          settledCurrent = undefined
                          finishTurn(outcomeAfterHook ?? { ok: false, error: signal.reason })
                          return
                        }
                        if (!evaluated || evaluated.selection?.fingerprint !== selectedOwner.bridge?.fingerprint) {
                          releaseUnwritten()
                          unsentSteer = steered
                          acceptingSteers = false
                          releaseSteering()
                          return
                        }
                        const steeredHash =
                          evaluated.contextInstructions === undefined
                            ? undefined
                            : fingerprint([evaluated.contextInstructions])
                        if (evaluated.contextInstructions !== undefined && activeContextHash !== steeredHash) {
                          steerSendContext = evaluated.contextInstructions
                          nextSteerContextHash = steeredHash
                        } else if (evaluated.contextInstructions === undefined && activeContextHash !== undefined) {
                          steerSendContext = CONTEXT_INSTRUCTIONS_REMOVED
                          nextSteerContextHash = undefined
                        }
                      }
                      // Validate/assemble steer prompt and attachments before entering dispatching so
                      // unsupported attachments never poison KV dispatching or abort the active turn.
                      const steeredIDs = steered.map((message) => message.id)
                      let steerPrompt: ReturnType<typeof content>
                      try {
                        steerPrompt = content([], steered, input.model, peer.image, {
                          audio: peer.audio === true,
                          embeddedContext: peer.embeddedContext === true,
                          backendID: input.backend.id,
                          contextInstructions: steerSendContext,
                          agent: { id: input.agent, instructions: input.agentInstructions, system: input.agentSystem },
                          commands: selectedOwner.commands(),
                        })
                      } catch (error) {
                        releaseUnwritten()
                        for (const id of steeredIDs) rejectedSteerIDs.add(id)
                        rejectedSteers.push({
                          ids: steeredIDs,
                          error: {
                            type: "unknown",
                            message: `${input.backend.name}: ${error instanceof Error ? error.message : String(error)}`,
                          },
                        })
                        if (releaseSteering()) return
                        if (steerQueued) continue
                        return
                      }
                      // Unconditionally recheck live eligibility (permissions, config, policy, and
                      // occupancy) and capture a fresh pre-write snapshot owned by currentSegment.
                      let candidateSnapshot: Snapshot.ID | undefined = segmentPreSteerSnapshot
                      let candidateSnapshotOwner: Segment | undefined = candidateSnapshot ? currentSegment : undefined
                      let candidateSnapshotActivity = candidateSnapshotOwner ? candidateSnapshotOwner.activityVersion : -1
                      let snapshotRetries = 0
                      let nextRpc: Promise<PromptResponse> | undefined
                      let nextWritten: Promise<void> | undefined
                      while (true) {
                        if (pendingPermissions.size > 0 || peer.permissionPending?.() === true) {
                          // Invalidate any pre-permission snapshot because A1's approved tool may edit
                          // files and complete before P2 is written.
                          candidateSnapshot = undefined
                          candidateSnapshotOwner = undefined
                          candidateSnapshotActivity = -1
                          await waitPermissionFence()
                        }
                        const outcomeBeforeReval = readSettled()
                        if (signal.aborted || turnSettled || outcomeBeforeReval) {
                          releaseUnwritten()
                          unsentSteer = steered
                          steering = false
                          settledCurrent = undefined
                          finishTurn(outcomeBeforeReval ?? { ok: false, error: signal.reason })
                          return
                        }
                        if (input.revalidateSteer) {
                          const stillValid = await runEffect(input.revalidateSteer(getLatestUsage), {
                            signal: steerSignal,
                          }).catch(() => false)
                          const outcomeAfterReval = readSettled()
                          if (signal.aborted || turnSettled || outcomeAfterReval) {
                            releaseUnwritten()
                            unsentSteer = steered
                            steering = false
                            settledCurrent = undefined
                            finishTurn(outcomeAfterReval ?? { ok: false, error: signal.reason })
                            return
                          }
                          if (!stillValid) {
                            releaseUnwritten()
                            unsentSteer = steered
                            acceptingSteers = false
                            releaseSteering()
                            return
                          }
                        }
                        // Capture a fresh pre-write snapshot owned by the current segment and activity version.
                        if (
                          !segmentOverlappedSteer &&
                          (!candidateSnapshot ||
                            candidateSnapshotOwner !== currentSegment ||
                            candidateSnapshotOwner.activityVersion !== candidateSnapshotActivity)
                        ) {
                          candidateSnapshot = undefined
                          candidateSnapshotOwner = undefined
                          candidateSnapshotActivity = -1
                          if (!signal.aborted && !turnSettled) {
                            const snapOwner = currentSegment
                            const snapActivity = snapOwner.activityVersion
                            const captured = await runEffect(snapshots.capture(), { signal: steerSignal }).catch(
                              () => undefined,
                            )
                            if (
                              captured &&
                              snapOwner === currentSegment &&
                              snapOwner.activityVersion === snapActivity
                            ) {
                              candidateSnapshot = captured
                              candidateSnapshotOwner = snapOwner
                              candidateSnapshotActivity = snapActivity
                            }
                          }
                        }
                        // Pre-check before touching KV so obvious aborts/fences/policy changes exit cleanly.
                        const preCommitOutcome = readSettled()
                        if (signal.aborted || turnSettled || preCommitOutcome) {
                          releaseUnwritten()
                          unsentSteer = steered
                          steering = false
                          settledCurrent = undefined
                          finishTurn(preCommitOutcome ?? { ok: false, error: signal.reason })
                          return
                        }
                        if (pendingPermissions.size > 0 || peer.permissionPending?.() === true) {
                          candidateSnapshot = undefined
                          candidateSnapshotOwner = undefined
                          candidateSnapshotActivity = -1
                          continue
                        }
                        if (
                          configStale ||
                          (input.steerUsageAllowed && !input.steerUsageAllowed(getLatestUsage())) ||
                          (input.steerConfigAllowed && !input.steerConfigAllowed())
                        ) {
                          releaseUnwritten()
                          unsentSteer = steered
                          acceptingSteers = false
                          releaseSteering()
                          return
                        }
                        const dispatchSync = ():
                          | "dispatched"
                          | "retry"
                          | "ineligible"
                          | "aborted"
                          | "settled-carry"
                          | "settled-fail" => {
                          if (signal.aborted || turnSettled) return "aborted"
                          const finalOutcome = readSettled()
                          if (finalOutcome) {
                            return finalOutcome.ok &&
                              finalOutcome.response.stopReason !== "refusal" &&
                              finalOutcome.response.stopReason !== "cancelled"
                              ? "settled-carry"
                              : "settled-fail"
                          }
                          if (pendingPermissions.size > 0 || peer.permissionPending?.() === true) return "retry"
                          if (
                            configStale ||
                            (input.steerUsageAllowed && !input.steerUsageAllowed(getLatestUsage())) ||
                            (input.steerConfigAllowed && !input.steerConfigAllowed())
                          )
                            return "ineligible"
                          if (
                            !segmentOverlappedSteer &&
                            (!candidateSnapshot ||
                              candidateSnapshotOwner !== currentSegment ||
                              candidateSnapshotOwner.activityVersion !== candidateSnapshotActivity)
                          ) {
                            if (snapshotRetries < 3) {
                              snapshotRetries += 1
                              return "retry"
                            }
                            segmentOverlappedSteer = true
                          }
                          if (trace) {
                            trace("prompt.steer", {
                              messageIDs: steerPrompt.userMessageIDs.map(traceID),
                              currentTextBlocks: steerPrompt.blocks.filter((part) => part.type === "text").length,
                            })
                          }
                          const overlapsActiveWork =
                            currentSegment.output?.hasUnsettledTools() === true ||
                            currentSegment.activeBridgeCalls.size > 0
                          if (overlapsActiveWork) segmentOverlappedSteer = true
                          if (!segmentOverlappedSteer && candidateSnapshot && candidateSnapshotOwner === currentSegment) {
                            segmentPreSteerSnapshot ??= candidateSnapshot
                            for (const id of steeredIDs) {
                              if (!steerStartSnapshots.has(id)) steerStartSnapshots.set(id, candidateSnapshot)
                            }
                          }
                          for (const message of steered) {
                            expectedEntries.push({ id: message.id, hash: fingerprint([message]) })
                          }
                          dispatchedSteerMessages.push(...steered)
                          const steerCommittedContextHash =
                            steerSendContext === undefined || steerPrompt.contextInstructionsSent
                              ? nextSteerContextHash
                              : activeContextHash
                          activeContextHash = steerCommittedContextHash
                          for (const id of steeredIDs) dispatchedSteerIDs.push(id)
                          steeredThisRun = true
                          steeredThisRunOuter = true
                          for (const id of steeredIDs) trackUnwritten(id)
                          const written = Promise.withResolvers<void>()
                          const nextSeq = ++rpcSeq
                          const record: RpcRecord = {
                            seq: nextSeq,
                            owner: undefined,
                            settled: false,
                            written: false,
                          }
                          rpcRecords.set(nextSeq, record)
                          unclaimedSteerRpcs.push(nextSeq)
                          let armed = false
                          const armOnce = () => {
                            if (armed) return
                            armed = true
                            armSteerAttribution(steeredIDs)
                          }
                          let externalContextPersisted = false
                          const confirmSteerContext = () => {
                            if (externalContextPersisted) return
                            externalContextPersisted = true
                            persistExternalContext(steerCommittedContextHash, nextMcpHash)
                          }
                          nextRpc = trackPromptRpc(peer.steer!(steerPrompt.blocks, () => {
                            record.written = true
                            confirmSteerContext()
                            for (const id of steeredIDs) confirmedSteerIDs.add(id)
                            releaseUnwritten()
                            void runSerialized(armOnce)
                            written.resolve()
                            trace?.("prompt.steer.written")
                          }))
                          nextWritten = Promise.race([written.promise, peer.closed.catch(() => undefined)])
                          void nextRpc.then(
                            () => {
                              confirmSteerContext()
                              for (const id of steeredIDs) confirmedSteerIDs.add(id)
                              if (!record.written) {
                                // A response before the wire write confirms is an ambiguous
                                // attribution boundary: keep file ownership conservative.
                                segmentOverlappedSteer = true
                                steerBoundaryDirty = true
                                for (const id of steeredIDs) steerStartSnapshots.delete(id)
                                releaseUnwritten()
                                void runSerialized(armOnce)
                              }
                              written.resolve()
                            },
                            () => written.resolve(),
                          )
                          watchRpc(nextSeq, nextRpc)
                          return "dispatched"
                        }
                        const commitEffect = input.commitSteerDispatch
                          ? input.commitSteerDispatch(steeredIDs, getLatestUsage, dispatchSync)
                          : Effect.uninterruptible(
                              Effect.gen(function* () {
                                yield* markDispatchingSteer(kv, unsentKey, steeredIDs, {
                                  agent: input.agent,
                                  model: input.model,
                                  backendID: input.backend.id,
                                })
                                const outcome = yield* Effect.sync(dispatchSync)
                                if (outcome !== "dispatched") {
                                  yield* db
                                    .transaction(() => restorePendingSteer(kv, unsentKey, steeredIDs), {
                                      behavior: "immediate",
                                    })
                                    .pipe(Effect.ignore)
                                }
                                return outcome
                              }),
                            )
                        let lockedOutcome:
                          | "dispatched"
                          | "retry"
                          | "ineligible"
                          | "aborted"
                          | "settled-carry"
                          | "settled-fail"
                          | undefined
                        const dispatchEffect = input.commitSteerDispatch
                          ? Effect.uninterruptible(
                              Effect.gen(function* () {
                                const outcome = yield* commitEffect
                                lockedOutcome = outcome
                                if (outcome === "dispatched" && nextWritten) {
                                  const pendingWrite = nextWritten
                                  yield* Effect.callback<void>((resume) => {
                                    let done = false
                                    const finish = () => {
                                      if (done) return
                                      done = true
                                      steerSignal.removeEventListener("abort", onAbort)
                                      resume(Effect.void)
                                    }
                                    const onAbort = () => {
                                      // Turn is ending while the steer frame is still unwritten: close the peer before
                                      // releasing the account lock so the queued frame cannot be written after a switch.
                                      void remove(input.sessionID, selectedOwner).finally(finish)
                                    }
                                    if (steerSignal.aborted) {
                                      onAbort()
                                      return
                                    }
                                    steerSignal.addEventListener("abort", onAbort, { once: true })
                                    void pendingWrite.then(finish)
                                    return Effect.sync(() => {
                                      steerSignal.removeEventListener("abort", onAbort)
                                    })
                                  })
                                }
                                return outcome
                              }),
                            )
                          : commitEffect
                        // Waiting to acquire the account lock responds to steerSignal abort or current RPC
                        // settlement, while once acquired dispatchEffect runs uninterruptibly until written or peer close.
                        const attemptLockAbort = new AbortController()
                        lockWaitAbort = attemptLockAbort
                        if (settledCurrent) attemptLockAbort.abort()
                        const lockSignal = AbortSignal.any([steerSignal, attemptLockAbort.signal])
                        const dispatchOutcome = await runEffect(
                          input.withAccountLock ? input.withAccountLock(dispatchEffect) : dispatchEffect,
                          { signal: lockSignal },
                        )
                          .catch(() => lockedOutcome ?? ("aborted" as const))
                          .finally(() => {
                            if (lockWaitAbort === attemptLockAbort) lockWaitAbort = undefined
                          })
                        if (dispatchOutcome === "dispatched") break
                        if (dispatchOutcome === "retry") {
                          candidateSnapshot = undefined
                          candidateSnapshotOwner = undefined
                          candidateSnapshotActivity = -1
                          continue
                        }
                        if (dispatchOutcome === "ineligible") {
                          releaseUnwritten()
                          unsentSteer = steered
                          acceptingSteers = false
                          releaseSteering()
                          return
                        }
                        // aborted | settled-carry | settled-fail
                        releaseUnwritten()
                        unsentSteer = steered
                        const finalOutcome = readSettled()
                        steering = false
                        settledCurrent = undefined
                        finishTurn(finalOutcome ?? { ok: false, error: signal.reason })
                        return
                      }
                      if (nextRpc && nextWritten) {
                        await Promise.race([
                          nextWritten,
                          nextRpc.then(
                            () => {},
                            () => {},
                          ),
                          new Promise<void>((resolve) =>
                            steerSignal.addEventListener("abort", () => resolve(), { once: true }),
                          ),
                        ])
                      }
                      if (releaseSteering()) return
                    } catch (error) {
                      releaseUnwritten()
                      steering = false
                      finishTurn({ ok: false, error })
                      return
                    }
                    if (!steerQueued) return
                  }
                }

                scheduleSteer = () => {
                  if (!acceptingSteers || turnSettled || signal.aborted) return
                  if (steering || committingToolBatch) {
                    steerQueued = true
                    return
                  }
                  const run = runSteer().finally(() => {
                    if (activeSteer === run) activeSteer = undefined
                  })
                  activeSteer = run
                }

                const steerSubFiber =
                  acceptingSteers
                    ? await runEffect(
                        bus
                          .subscribe([
                            SessionEvent.InboxEnqueued,
                            SessionEvent.InboxDeliveryChanged,
                            SessionEvent.InboxCancelled,
                          ])
                          .pipe(
                            Stream.runForEach((event) =>
                              event.data.sessionID === input.sessionID
                                ? Effect.sync(() => scheduleSteer())
                                : Effect.void,
                            ),
                            Effect.forkIn(fragmentScope, { startImmediately: true }),
                          ),
                      )
                    : undefined

                const onAbortTurn = () => {
                  acceptingSteers = false
                  finishTurn({ ok: false, error: signal.reason })
                }
                signal.addEventListener("abort", onAbortTurn, { once: true })

                try {
                  signal.throwIfAborted()
                  if (closing || input.interruption?.() !== undefined) throw new Error("Step interrupted")
                  if (selectedOwner.closed || accountEpoch(input.backend.providerID) !== startEpoch) {
                    await remove(input.sessionID, selectedOwner)
                    throw new Error(`Active ${input.backend.name} account changed`)
                  }
                  if (sessionStale) {
                    await remove(input.sessionID, selectedOwner)
                    throw new Error("Retry cancelled because session configuration changed")
                  }
                  if (catalogVersion !== verifiedCatalogVersion) {
                    // A late location-wide catalog event arrived between startAssistant/Step.Started and write:
                    // re-verify the exact account/launcher/session state and refresh the starting snapshot. A
                    // second unrelated catalog event during capture retries the pair, but persistent churn is
                    // bounded so dispatch cannot wait forever. Only a stable capture becomes the revert boundary.
                    let refreshed: Snapshot.ID | undefined
                    for (let pass = 0; pass < 3; pass++) {
                      const lateVersion = catalogVersion
                      await assertAccountCurrent()
                      await assertSessionCurrent()
                      signal.throwIfAborted()
                      if (closing || input.interruption?.() !== undefined) throw new Error("Step interrupted")
                      if (selectedOwner.closed || accountEpoch(input.backend.providerID) !== startEpoch) {
                        await remove(input.sessionID, selectedOwner)
                        throw new Error(`Active ${input.backend.name} account changed`)
                      }
                      if (sessionStale) {
                        await remove(input.sessionID, selectedOwner)
                        throw new Error("Retry cancelled because session configuration changed")
                      }
                      if (catalogVersion !== lateVersion) continue
                      const candidate = await runEffect(snapshots.capture())
                      if (sessionStale || catalogVersion !== lateVersion) continue
                      refreshed = candidate
                      verifiedCatalogVersion = lateVersion
                      break
                    }
                    if (catalogVersion !== verifiedCatalogVersion) {
                      await remove(input.sessionID, selectedOwner)
                      throw new Error("Retry cancelled because session configuration did not stabilize")
                    }
                    initialSnapshot.value = refreshed
                    initialSegment.startSnapshot = refreshed
                    lateRefreshedStart = refreshed
                    if (refreshed === undefined) {
                      initialAssistantMetadata.acpStartSnapshotUnverified = true
                      retryStartUnverified = true
                    } else {
                      retryStartUnverified = false
                    }
                    if (retainedRetryBoundary) {
                      const refreshedBoundary = {
                        ...retainedRetryBoundary,
                        ...(refreshed === undefined ? { unverifiedStart: true } : { start: refreshed, snapshot: refreshed }),
                      }
                      if (refreshed !== undefined) delete refreshedBoundary.unverifiedStart
                      retainedRetryBoundary = refreshedBoundary
                    }
                  }
                  if (retainedRetryBoundary) {
                    // Persist the in-flight attempt before wire dispatch. If the process dies after written() but
                    // before the queued boundary removal commits, recovery must not treat this as an empty range.
                    retainedRetryBoundary = { ...retainedRetryBoundary, dispatching: true }
                    await runEffect(kv.set(retryKey, retainedRetryBoundary))
                  }
                  // Final synchronous gate right before peer.prompt(...) with zero async gap:
                  // catches any abort, shutdown, account switch, or catalog drift arriving during
                  // the last await (including snapshots.capture()) without looping async re-verifies.
                  signal.throwIfAborted()
                  if (closing || input.interruption?.() !== undefined) throw new Error("Step interrupted")
                  if (selectedOwner.closed || accountEpoch(input.backend.providerID) !== startEpoch) {
                    throw new Error(`Active ${input.backend.name} account changed`)
                  }
                  if (sessionStale || catalogVersion !== verifiedCatalogVersion) {
                    throw new Error("Retry cancelled because session configuration changed")
                  }
                  if (trace) {
                    const current = prompt.blocks.slice(prompt.currentOffset)
                    trace("prompt.assembled", {
                      messageIDs: prompt.userMessageIDs.map(traceID),
                      historyMessages: promptPrior.length,
                      currentTextBlocks: current.filter((part) => part.type === "text").length,
                      imageBlocks: current.filter((part) => part.type === "image").length,
                    })
                  }
                  const recoveryRecord = {
                    sessionId: peer.sessionId,
                    openCodeSessionID: input.sessionID,
                    cwd: input.cwd,
                    legacy: peer.legacy ?? false,
                    cursor: initialAssistantMessageID,
                    prefix: fingerprint([...effectivePrior, ...input.current]),
                    ...(nextMcpHash === undefined ? {} : { mcpInstructions: nextMcpHash }),
                    ...(prompt.runtimeInstructionsSent
                      ? { runtimeInstructions: runtimeHash }
                      : priorRuntimeHash === undefined
                        ? {}
                        : { runtimeInstructions: priorRuntimeHash }),
                    ...(initialContextHash === undefined ? {} : { contextInstructions: initialContextHash }),
                    ...(nextInstructionsHash === undefined ? {} : { instructionsHash: nextInstructionsHash }),
                    ...(nextInstructionsSent ? {} : { instructionsSent: false }),
                    ...(selectedOwner.launchKey === undefined ? {} : { launchKey: selectedOwner.launchKey }),
                    ...(input.account?.key ? { accountKey: input.account.key } : {}),
                    agentMode: peer.selectAgent !== undefined,
                    targetKey: selectedOwner.targetKey,
                  }
                  const initialRpc = trackPromptRpc(peer.prompt(prompt.blocks, () => {
                    dispatched = true
                    enqueue(Effect.uninterruptible(kv.set(recoveryBaseKey, recoveryRecord)))
                    persistExternalContext(initialContextHash, nextMcpHash)
                    if (retainedRetryBoundary) {
                      retainedRetryBoundary = undefined
                      enqueue(kv.remove(retryKey))
                    }
                    trace?.("prompt.written")
                    scheduleSteer()
                  }))
                  watchRpc(rpcSeq, initialRpc)
                  const response = await turnDone.promise
                  if (response.usage) recoveredPrimaryUsage = addUsage(recoveredPrimaryUsage, response.usage)
                  trace?.("peer.response", {
                    stopReason: stopReasons.has(response.stopReason) ? response.stopReason : "unknown",
                    usageReported: response.usage != null,
                  })
                  // Stop steers, unbind the MCP bridge, and cancel dangling permissions immediately
                  // at final RPC settlement — before draining slow projection writes.
                  acceptingSteers = false
                  steerLifetime.abort()
                  selectedOwner.bridge?.unbind()
                  permissionLifetime.abort()
                  selectedOwner.client.requestPermission = cancelled
                  selectedOwner.client.createElicitation = cancelElicitation
                  selectedOwner.client.sessionUpdate = () => {}
                  signal.throwIfAborted()
                  if (response.stopReason === "cancelled" && !permissionCancelled) {
                    peerCancelled = true
                    throw new AgentCancelledError()
                  }
                  await Promise.allSettled(pendingPermissions)
                  await eventChain
                  // Attach any remaining unclaimed steered RPCs (coalesced or untagged) to the final segment.
                  while (unclaimedSteerRpcs.length > 0) {
                    const seq = unclaimedSteerRpcs.shift()!
                    const record = rpcRecords.get(seq)
                    if (!record) continue
                    record.owner = currentSegment
                    if (!record.settled) currentSegment.outstandingRpcs.add(seq)
                    if (seq !== rpcSeq) {
                      if (record.usage) {
                        currentSegment.rpcUsage = addUsage(currentSegment.rpcUsage, record.usage)
                        record.usage = undefined
                      }
                      if (record.refused) currentSegment.refused = true
                    }
                  }
                  let lateQuota: AcpBackend.QuotaBanner | undefined
                  for (const segment of openSegments) {
                    if (segment.hasLateOutput) {
                      const late = segment.output?.end(input.backend.detectQuotaBanner)
                      if (late && !lateQuota) lateQuota = late
                    }
                    if (segment !== currentSegment && segment.deferredClose && !segment.usageFinalized) {
                      const deferred = segment.deferredClose
                      enqueue(
                        finalizeSegment(
                          segment,
                          deferred.boundarySnapshot,
                          deferred.prevFiles,
                          deferred.finish,
                          deferred.rawFinish,
                        ),
                      )
                    }
                  }
                  const quota = currentSegment.output?.end(input.backend.detectQuotaBanner) ?? lateQuota
                  if (!quota && !signal.aborted) {
                    currentSegment.output?.settleDeniedTools()
                    const stopNotice = permissionCancelled ? undefined : stopReasonNotice(response.stopReason)
                    if (
                      (response.stopReason === "end_turn" ||
                        (permissionCancelled && response.stopReason === "cancelled")) &&
                      !currentSegment.refused &&
                      currentSegment.output &&
                      !currentSegment.output.wroteText()
                    ) {
                      const denials = currentSegment.output.permissionDenials()
                      if (denials.length > 0) {
                        currentSegment.output.appendText(formatPermissionDenialSummary(denials))
                      } else if (!stopNotice && !currentSegment.output.hasTools()) {
                        currentSegment.output.appendText("The ACP agent finished the turn without returning a response.")
                      }
                    }
                    if (stopNotice) currentSegment.output?.appendText(stopNotice)
                  }
                  await drainWrites()
                  if (quota) {
                    throw new QuotaError(
                      typeof quota === "string" ? quota : quota.message,
                      typeof quota === "string" ? undefined : quota.retryAfterMs,
                    )
                  }
                  const finalUsage = addUsage(currentSegment.rpcUsage, response.usage)
                  currentSegment.rpcUsage = undefined
                  currentSegment.usageFinalized = true
                  recoveredPrimaryUsage = undefined
                  const finalMessageId =
                    currentSegment.lastMessageId ??
                    [...openSegments]
                      .reverse()
                      .find(
                        (segment) =>
                          segment.originRpcSeq === currentSegment.originRpcSeq && segment.lastMessageId !== undefined,
                      )?.lastMessageId
                  return {
                    peer,
                    owner: selectedOwner,
                    effectivePrior,
                    response,
                    usage: finalUsage,
                    usageUpdate: latestUsageUpdate,
                    segmentUsageUpdate: currentSegment.usageUpdate,
                    mcpInstructions: nextMcpHash,
                    runtimeInstructions: prompt.runtimeInstructionsSent ? runtimeHash : priorRuntimeHash,
                    contextInstructions: activeContextHash,
                    instructionsHash: nextInstructionsHash,
                    instructionsSent: nextInstructionsSent,
                    ...(finalMessageId === undefined ? {} : { messageId: finalMessageId }),
                    steeredThisRun,
                    steeredSinceSegmentStart,
                    orderReconcilable,
                    steeredIDsSinceLastRollover: [...steeredIDsSinceLastRollover],
                  }
                } finally {
                  acceptingSteers = false
                  turnSettled = true
                  steerLifetime.abort()
                  notifySteerWaiters()
                  if ((signal.aborted || peerCancelled) && pendingPromptRpcs.size > 0) {
                    void peer.cancel().catch(() => {})
                    await waitForSettled([...pendingPromptRpcs], CANCEL_CONFIRM_MS)
                  }
                  if (activeSteer) await activeSteer.catch(() => {})
                  signal.removeEventListener("abort", onAbortTurn)
                  stopPermissionFence?.()
                  if (steerSubFiber) await runEffect(Fiber.interrupt(steerSubFiber)).catch(() => {})
                  stopListening()
                  selectedOwner.bridge?.unbind()
                  permissionLifetime.abort()
                  selectedOwner.client.requestPermission = cancelled
                  selectedOwner.client.createElicitation = cancelElicitation
                  selectedOwner.client.sessionUpdate = () => {}
                  for (const notify of [...permissionFenceWaiters]) notify()
                  permissionFenceWaiters.clear()
                  await Promise.allSettled(pendingPermissions)
                  await eventChain.catch(() => {})
                  if (peerCancelled && !signal.aborted && !closing && input.interruption?.() === undefined) {
                    for (const segment of openSegments) {
                      if (!segment.ended) segment.output?.settleDeniedTools()
                    }
                    await drainWrites().catch(() => {})
                  }
                  for (const segment of openSegments) {
                    if (!segment.ended) {
                      const cleanup = segment.output?.end(input.backend.detectQuotaBanner)
                      if (cleanup && !cleanupQuota) cleanupQuota = cleanup
                    }
                    if (segment !== currentSegment && segment.deferredClose && !segment.usageFinalized) {
                      const deferred = segment.deferredClose
                      enqueue(
                        finalizeSegment(
                          segment,
                          deferred.boundarySnapshot,
                          deferred.prevFiles,
                          deferred.finish,
                          deferred.rawFinish,
                        ),
                      )
                    }
                  }
                }
                } finally {
                  unlistenCommitted?.()
                  if (unlistenConfig) await runEffect(unlistenConfig).catch(() => {})
                  selectedOwner.activeTurns = Math.max(0, selectedOwner.activeTurns - 1)
                  if (selectedOwner.activeTurns === 0 && selectedOwner.retireAfterTurn) {
                    void remove(input.sessionID, selectedOwner).catch(() => {})
                  } else if (selectedOwner.activeTurns === 0 && !selectedOwner.closed) {
                    armIdle(input.sessionID, selectedOwner)
                  }
                }
              })().finally(() => releaseExternalTarget?.())
              return task.catch((cause) => {
                writes.signal.throwIfAborted()
                if (
                  cleanupQuota &&
                  !signal.aborted &&
                  !(cause instanceof QuotaError) &&
                  !(cause instanceof AgentCancelledError)
                )
                  throw new QuotaError(
                    typeof cleanupQuota === "string" ? cleanupQuota : cleanupQuota.message,
                    typeof cleanupQuota === "string" ? undefined : cleanupQuota.retryAfterMs,
                  )
                throw cause
              })
            },
            catch: (cause) => {
              if (cause instanceof AgentCancelledError)
                return { type: "aborted" as const, message: cause.message }
              if (cause instanceof QuotaError)
                return {
                  type: "provider.quota" as const,
                  message: cause.message,
                  ...(cause.retryAfterMs === undefined ? {} : { retryAfterMs: cause.retryAfterMs }),
                }
              const detected = detectQuotaInError(input.backend, cause)
              if (detected) {
                const quota = quotaErrorText(detected)
                return {
                  type: "provider.quota" as const,
                  message: quota.message,
                  ...(quota.retryAfterMs === undefined ? {} : { retryAfterMs: quota.retryAfterMs }),
                }
              }
              return {
                type: "unknown" as const,
                message: `${input.backend.name}: ${cause instanceof Error ? cause.message : String(cause)}`,
              }
            },
          }),
        ).pipe(Effect.exit)
        const reason = input.interruption?.()
        const shuttingDown = reason !== "user" && (closing || reason === "shutdown" || Exit.hasInterrupts(result))
        const aborted = Exit.hasInterrupts(result) || shuttingDown
        const failureError = Exit.isFailure(result) ? Option.getOrUndefined(Cause.findErrorOption(result.cause)) : undefined
        if (
          failureError?.type === "provider.quota" &&
          failureError.retryAfterMs !== undefined &&
          input.backend.providerID === Provider.ID.antigravity &&
          input.account?.key &&
          !input.account.key.startsWith("config:")
        ) {
          const now = yield* Clock.currentTimeMillis
          yield* recordAntigravityQuotaCooldown(kv, {
            credentialID: input.account.key,
            retryAfterMs: failureError.retryAfterMs,
            now,
          })
        }
        if (Exit.isFailure(result)) {
          trace?.(aborted ? "interrupted" : "failed")
          yield* Effect.promise(async () => {
            await task?.catch(() => {})
            await remove(input.sessionID)
            await drainWrites().catch(() => {})
          })
        }
        if (Exit.isFailure(result) && shuttingDown && (!assistantStarted || retainedRetryBoundary)) {
          // Server shutdown arrived before the prompt was written to the peer: leave no failed
          // assistant message and keep the claim/checkpoint so startup recovery can dispatch it.
          return yield* Effect.interrupt
        }
        for (const segment of openSegments) {
          if (segment.hasLateOutput) yield* segment.publisher.flush()
        }
        yield* currentSegment.publisher.flush()
        if (Exit.isSuccess(result) || currentSegment.produced) yield* currentSegment.publisher.streamed()
        // Until the next prompt is confirmed written, the prior attempt owns the file boundary.
        // Capturing now would include unrelated edits made during backoff or peer setup.
        const settledSnapshot = retainedRetryBoundary?.snapshot !== undefined ? yield* snapshots.capture() : undefined
        const settledSnapshotUnverified =
          retainedRetryBoundary?.snapshot !== undefined && settledSnapshot === undefined
        const end = retainedRetryBoundary
          ? retainedRetryBoundary.snapshot
          : dispatched
            ? yield* snapshots.capture()
            : undefined
        const files = retainedRetryBoundary
          ? retainedRetryBoundary.files
          : dispatched
            ? yield* snapshotDiff(currentSegment.startSnapshot, end)
            : []
        const persistedHandoff = yield* loadSteerHandoff(kv, unsentKey)
        const currentInputIDs = new Set(currentInputIDsList)
        const filteredPersisted = persistedHandoff.pending.filter(
          (id) => !currentInputIDs.has(id) && !rejectedSteerIDs.has(id),
        )
        const resolvedUnsentIDs =
          unsentSteer && unsentSteer.length > 0
            ? unsentSteer.map((message) => message.id)
            : filteredPersisted.length > 0
              ? filteredPersisted
              : undefined
        const confirmedDispatchedIDs = dispatchedSteerIDs.filter((id) => confirmedSteerIDs.has(id))
        const unconfirmedDispatchedIDs = dispatchedSteerIDs.filter((id) => !confirmedSteerIDs.has(id))
        const clearAttemptCommit =
          confirmedDispatchedIDs.length > 0 || input.retryBoundary
            ? () =>
                Effect.gen(function* () {
                  if (confirmedDispatchedIDs.length > 0)
                    yield* clearDispatchingSteer(kv, unsentKey, confirmedDispatchedIDs)
                  if (input.retryBoundary) yield* kv.remove(retryKey)
                })
            : undefined
        const clearHandoffCommit = (clearPending: boolean) => {
          const hasDispatched = confirmedDispatchedIDs.length > 0
          const hasPending = clearPending && resolvedUnsentIDs !== undefined && resolvedUnsentIDs.length > 0
          if (!hasDispatched && !hasPending) return undefined
          return () =>
            Effect.gen(function* () {
              if (hasDispatched) yield* clearDispatchingSteer(kv, unsentKey, confirmedDispatchedIDs)
              if (hasPending) yield* clearPendingSteer(kv, unsentKey, resolvedUnsentIDs)
            })
        }
        const unconfirmedFailureEvents = (aborted: boolean, detail: string) =>
          Effect.gen(function* () {
            if (unconfirmedDispatchedIDs.length === 0) return [] as const
            const unconfirmedID = SessionMessage.ID.create()
            const unconfirmedStarted = yield* Clock.currentTimeMillis
            const unconfirmedError = aborted
              ? ({ type: "aborted", message: detail } as const)
              : ({ type: "unknown", message: detail } as const)
            return [
              [
                SessionEvent.Step.Started,
                {
                  sessionID: input.sessionID,
                  agent: input.agent,
                  model: input.model,
                  assistantMessageID: unconfirmedID,
                  snapshot: end,
                  started: unconfirmedStarted,
                },
                { metadata: { acpBackend: input.backend.id } },
              ] as const,
              [
                SessionEvent.Step.Failed,
                {
                  sessionID: input.sessionID,
                  assistantMessageID: unconfirmedID,
                  error: unconfirmedError,
                  native: { acpBackend: input.backend.id },
                  snapshot: end,
                  files: [],
                },
                { commit: () => clearDispatchingSteer(kv, unsentKey, unconfirmedDispatchedIDs) },
              ] as const,
            ] as const
          })
        const unsentFailureEvents = (aborted: boolean, detail: string) =>
          Effect.gen(function* () {
            if (!resolvedUnsentIDs || resolvedUnsentIDs.length === 0) return [] as const
            const unsentID = SessionMessage.ID.create()
            const unsentStarted = yield* Clock.currentTimeMillis
            const unsentError = aborted
              ? ({ type: "aborted", message: detail } as const)
              : ({ type: "unknown", message: detail } as const)
            return [
              [
                SessionEvent.Step.Started,
                {
                  sessionID: input.sessionID,
                  agent: input.agent,
                  model: input.model,
                  assistantMessageID: unsentID,
                  snapshot: end,
                  started: unsentStarted,
                },
                { metadata: { acpBackend: input.backend.id } },
              ] as const,
              [
                SessionEvent.Step.Failed,
                {
                  sessionID: input.sessionID,
                  assistantMessageID: unsentID,
                  error: unsentError,
                  native: { acpBackend: input.backend.id },
                  snapshot: end,
                  files: [],
                },
                { commit: () => clearPendingSteer(kv, unsentKey, resolvedUnsentIDs) },
              ] as const,
            ] as const
          })
        const settleRejectedSteers = Effect.gen(function* () {
          for (const rejected of rejectedSteers) {
            const rejectedID = SessionMessage.ID.create()
            const rejectedStarted = yield* Clock.currentTimeMillis
            yield* bus.publishAll([
              [
                SessionEvent.Step.Started,
                {
                  sessionID: input.sessionID,
                  agent: input.agent,
                  model: input.model,
                  assistantMessageID: rejectedID,
                  snapshot: end,
                  started: rejectedStarted,
                },
                { metadata: { acpBackend: input.backend.id } },
              ],
              [
                SessionEvent.Step.Failed,
                {
                  sessionID: input.sessionID,
                  assistantMessageID: rejectedID,
                  error: rejected.error,
                  native: { acpBackend: input.backend.id },
                  snapshot: end,
                  files: [],
                },
                { commit: () => clearPendingSteer(kv, unsentKey, rejected.ids) },
              ],
            ])
          }
        })
        const combineFileBoundary = (unattributed: readonly string[], endSnapshot?: Snapshot.ID) => {
          const unresolved: string[] = []
          const steers: Array<{ messageID: string; start: Snapshot.ID; snapshot: Snapshot.ID }> = []
          // Overlapped pre-steer tools or post-steer work accepted before rollover make the captured
          // pre-write snapshot inseparable from this segment's file changes; decline instead of
          // publishing a range that could revert an earlier turn's edits.
          const steerRangeSafe = !segmentOverlappedSteer && !steerBoundaryDirty
          for (const id of unattributed) {
            const start = steerRangeSafe ? steerStartSnapshots.get(id) : undefined
            if (start !== undefined && endSnapshot !== undefined) {
              if (start !== endSnapshot) steers.push({ messageID: id, start, snapshot: endSnapshot })
            } else {
              unresolved.push(id)
            }
          }
          const hasUnattributed = unresolved.length > 0
          const runStartID = currentSegment.ambiguousRunStartMessageID
          if (!hasUnattributed && steers.length === 0 && !runStartID) return undefined
          return {
            ambiguous: true as const,
            ...(runStartID ? { runStartMessageID: runStartID } : {}),
            ...(hasUnattributed ? { unattributedSteers: unresolved } : {}),
            ...(steers.length > 0 ? { steers } : {}),
          }
        }
        const failureFileBoundary = combineFileBoundary(
          steeredThisRunOuter && steeredSinceSegmentStartOuter ? steeredIDsSinceLastRolloverOuter : [],
        )
        if (Exit.isFailure(result)) {
          if (!assistantStarted) {
            yield* initialSegment.publisher.startAssistant(
              input.carriedUnsent ? () => clearPendingSteer(kv, unsentKey, currentInputIDsList) : undefined,
            )
            yield* kv.remove(pending)
          }
          const error = aborted
            ? ({ type: "aborted", message: "Step interrupted" } as const)
            : Option.getOrElse(Cause.findErrorOption(result.cause), () => ({
                type: "unknown" as const,
                message: `${input.backend.name}: ${Cause.pretty(result.cause)}`,
              }))
          if (
            !aborted &&
            !shuttingDown &&
            error.type.startsWith("provider.") &&
            input.retryAttempt !== undefined &&
            input.retryProviderFailure &&
            dispatchedSteerIDs.length === 0 &&
            rejectedSteers.length === 0
          ) {
            const decision = yield* input.retryProviderFailure(input.retryAttempt, error)
            if (decision.retry) {
              const hasOutput = openSegments.some(
                (segment) => segment.output?.wrote() || segment.hadBridgeTool,
              )
              const simpleRetry =
                !hasOutput && openSegments.length === 1 && currentSegment === initialSegment && !decision.configChanged
              if (simpleRetry) {
                const boundary: RetryBoundary = retainedRetryBoundary ?? {
                  assistantMessageID: currentSegment.assistantMessageID,
                  ...(currentSegment.startSnapshot === undefined ? {} : { start: currentSegment.startSnapshot }),
                  ...(end === undefined ? {} : { snapshot: end }),
                  ...(files === undefined ? {} : { files }),
                  ...(priorRanges.length === 0 ? {} : { ranges: priorRanges }),
                  ...(retryStartUnverified ? { unverifiedStart: true } : {}),
                }
                yield* bus.publish(
                  SessionEvent.RetryScheduled,
                  {
                    sessionID: input.sessionID,
                    assistantMessageID: boundary.assistantMessageID,
                    attempt: input.retryAttempt,
                    at: (yield* Clock.currentTimeMillis) + (decision.delay ?? 0),
                    error,
                  },
                  { commit: () => kv.set(retryKey, boundary) },
                )
                if (recoveredPrimaryUsage) {
                  const recoveredUsage = recoveredPrimaryUsage
                  recoveredPrimaryUsage = undefined
                  yield* bus.publish(SessionEvent.UsageRecorded, {
                    sessionID: input.sessionID,
                    source: "generate",
                    cost: usageCost(recoveredUsage, input.modelCost, currentSegment.usageUpdate),
                    tokens: contextTokens(recoveredUsage, currentSegment.usageUpdate),
                  })
                }
                scheduledRetry = boundary
                return {
                  retry: decision.delay ?? 0,
                  continuation: false as const,
                  retryBoundary: boundary,
                  startSnapshot: currentSegment.startSnapshot,
                }
              }
              // Output or bridge tools already ran, or the hook switched configuration. Keep the completed partial
              // response durable and continue in a fresh step instead of replaying the turn and its tool calls.
              if (!currentSegment.ended) {
                yield* currentSegment.publisher.failUnsettledTools({
                  type: "tool.result-missing",
                  message: "The ACP agent started this tool but the response stopped before reporting whether it finished.",
                })
                const segUsage = addUsage(currentSegment.rpcUsage, recoveredPrimaryUsage)
                currentSegment.rpcUsage = undefined
                recoveredPrimaryUsage = undefined
                currentSegment.usageFinalized = true
                const segTokens = segUsage
                  ? contextTokens(segUsage, currentSegment.usageUpdate)
                  : { input: 0, output: 0, reasoning: 0, cache: { read: 0, write: 0 } }
                const segCost = usageCost(segUsage, input.modelCost, currentSegment.usageUpdate)
                const segFinish =
                  currentSegment.output?.hasTools() || currentSegment.hadBridgeTool ? ("tool-calls" as const) : ("stop" as const)
                const segNative = {
                  acpBackend: input.backend.id,
                  usageReported: segUsage != null,
                  ...(currentSegment.lastMessageId === undefined ? {} : { acpMessageId: currentSegment.lastMessageId }),
                  ...(publishedRetryRanges(currentSegment).length > 0
                    ? { acpFileRanges: publishedRetryRanges(currentSegment) }
                    : {}),
                  ...(currentSegment === initialSegment && lateRefreshedStart !== undefined
                    ? { acpStartSnapshot: lateRefreshedStart }
                    : {}),
                  ...(currentSegment === initialSegment && retryStartUnverified
                    ? { acpStartSnapshotUnverified: true }
                    : {}),
                }
                yield* bus.publish(
                  SessionEvent.Step.Ended,
                  {
                    sessionID: input.sessionID,
                    assistantMessageID: currentSegment.assistantMessageID,
                    finish: segFinish,
                    rawFinish: segFinish === "tool-calls" ? "tool_calls" : "end_turn",
                    native: segNative,
                    cost: segCost,
                    tokens: segTokens,
                    snapshot: end,
                    files,
                  },
                  {
                    commit: () =>
                      Effect.gen(function* () {
                        currentSegment.terminalPublished = true
                        currentSegment.ended = true
                        if (input.retryBoundary) yield* kv.remove(retryKey)
                        if (!isExternalSession) {
                          yield* kv.remove(recoveryBaseKey)
                          yield* kv.set(key, { sessionId: "", cursor: "" })
                        }
                      }),
                  },
                )
                currentSegment.terminalPublished = true
                currentSegment.ended = true
              }
              return {
                retry: decision.delay ?? 0,
                continuation: true as const,
                ...(decision.configChanged ? { configChanged: true as const } : {}),
              }
            }
          }
          failureUsageFinalized = true
          const failureUsageParts: PromptUsage[] = []
          if (!currentSegment.usageFinalized) {
            if (currentSegment.rpcUsage) failureUsageParts.push(currentSegment.rpcUsage)
            currentSegment.rpcUsage = undefined
          }
          if (recoveredPrimaryUsage) failureUsageParts.push(recoveredPrimaryUsage)
          recoveredPrimaryUsage = undefined
          for (const record of rpcRecords.values()) {
            if (record.owner === undefined && record.usage) {
              failureUsageParts.push(record.usage)
              record.usage = undefined
            }
          }
          const failureUsage = failureUsageParts.reduce<PromptUsage | undefined>(
            (total, part) => (total ? addUsage(total, part) : part),
            undefined,
          )
          const attachFailureUsage = failureUsage !== undefined && !currentSegment.ended && !currentSegment.usageFinalized
          if (failureUsage && !currentSegment.usageFinalized) currentSegment.usageFinalized = true
          const failureTokens = failureUsage ? contextTokens(failureUsage, currentSegment.usageUpdate) : undefined
          const failureCost = failureUsage
            ? usageCost(failureUsage, input.modelCost, currentSegment.usageUpdate)
            : undefined
          const unsentDetail = aborted
            ? "Mid-turn steer was not sent because the turn was interrupted"
            : `Mid-turn steer was not sent because the active ACP turn failed: ${error.message}`
          if (!currentSegment.ended) {
            yield* currentSegment.publisher.failUnsettledTools(error)
            yield* currentSegment.publisher.failAssistant(error)
          }
          const unconfirmedDetail = aborted
            ? "Mid-turn steer delivery was not confirmed before the turn was interrupted; it was not automatically replayed"
            : `Mid-turn steer delivery was not confirmed before the active ACP turn failed: ${error.message}`
          // Shutdown preserves the execution claim. Leave pending and unconfirmed-dispatch steers for
          // restart recovery, while still retiring confirmed-written IDs with the interrupted assistant.
          const unsentEvents = shuttingDown ? ([] as const) : yield* unsentFailureEvents(aborted, unsentDetail)
          const unconfirmedEvents = shuttingDown
            ? ([] as const)
            : yield* unconfirmedFailureEvents(aborted, unconfirmedDetail)
          const primaryEvent = !currentSegment.ended
            ? ([
                SessionEvent.Step.Failed,
                {
                  sessionID: input.sessionID,
                  assistantMessageID: currentSegment.assistantMessageID,
                  error,
                  native: {
                    acpBackend: input.backend.id,
                    ...(attachFailureUsage ? { usageReported: true } : {}),
                    ...(currentSegment.lastMessageId === undefined
                      ? {}
                      : { acpMessageId: currentSegment.lastMessageId }),
                    ...(failureFileBoundary ? { acpFileBoundary: failureFileBoundary } : {}),
                    ...(publishedRetryRanges(currentSegment).length > 0
                      ? { acpFileRanges: publishedRetryRanges(currentSegment) }
                      : {}),
                    ...(currentSegment === initialSegment && lateRefreshedStart !== undefined
                      ? { acpStartSnapshot: lateRefreshedStart }
                      : {}),
                    ...(currentSegment === initialSegment && retryStartUnverified
                      ? { acpStartSnapshotUnverified: true }
                      : {}),
                    ...(settledSnapshot && settledSnapshot !== end ? { acpSettledSnapshot: settledSnapshot } : {}),
                    ...(settledSnapshotUnverified ? { acpSettledSnapshotUnverified: true } : {}),
                  },
                  ...(attachFailureUsage ? { cost: failureCost, tokens: failureTokens } : {}),
                  snapshot: end,
                  files,
                },
                clearAttemptCommit ? { commit: clearAttemptCommit } : undefined,
              ] as const)
            : undefined
          // Commit the active turn's failure and any unsent/unconfirmed steer dispositions + KV retirement atomically.
          if (primaryEvent) {
            yield* bus.publishAll([primaryEvent, ...unconfirmedEvents, ...unsentEvents])
          } else if (unconfirmedEvents.length === 2 && unsentEvents.length === 2) {
            const combined = clearHandoffCommit(true)
            yield* bus.publishAll([
              unconfirmedEvents[0],
              unconfirmedEvents[1],
              unsentEvents[0],
              [unsentEvents[1][0], unsentEvents[1][1], combined ? { commit: combined } : unsentEvents[1][2]],
            ])
          } else if (unsentEvents.length === 2) {
            const combined = clearHandoffCommit(true)
            yield* bus.publishAll([
              unsentEvents[0],
              [unsentEvents[1][0], unsentEvents[1][1], combined ? { commit: combined } : unsentEvents[1][2]],
            ])
          } else if (unconfirmedEvents.length === 2) {
            const combined = clearHandoffCommit(false)
            const commit = combined
              ? () =>
                  combined().pipe(
                    Effect.andThen(unconfirmedEvents[1][2].commit()),
                  )
              : unconfirmedEvents[1][2].commit
            yield* bus.publishAll([unconfirmedEvents[0], [unconfirmedEvents[1][0], unconfirmedEvents[1][1], { commit }]])
          } else if (clearAttemptCommit) {
            yield* clearAttemptCommit()
          }
          if (!shuttingDown && rejectedSteers.length > 0) yield* settleRejectedSteers
          if (failureUsage && !attachFailureUsage) {
            yield* bus.publish(SessionEvent.UsageRecorded, {
              sessionID: input.sessionID,
              source: "generate",
              cost: failureCost!,
              tokens: failureTokens!,
            })
          }
          if (aborted) return yield* Effect.interrupt
          return yield* new StepFailedError({ error })
        }
        const {
          peer,
          owner: completedOwner,
          effectivePrior,
          response,
          usage,
          usageUpdate,
          segmentUsageUpdate,
          mcpInstructions: recordedMcp,
          runtimeInstructions: recordedRuntime,
          contextInstructions: recordedContext,
          instructionsHash: recordedInstructionsHash,
          instructionsSent: recordedInstructionsSent,
          messageId: recordedMessageId,
          steeredThisRun: didSteer,
          steeredSinceSegmentStart: finalSteeredWithoutRollover,
          orderReconcilable: finalOrderReconcilable,
          steeredIDsSinceLastRollover: unattributedSteers,
        } = result.value
        yield* currentSegment.publisher.failUnsettledTools({
          type: "tool.result-missing",
          message: "The ACP agent started this tool but ended the turn before reporting whether it finished.",
        })
        if (usageUpdate && usageUpdate.size > 0 && input.onContextLimit) yield* input.onContextLimit(usageUpdate.size)
        // Fall back to cumulative occupancy ONLY on the initial segment once ALL RPCs targeting it
        // have settled without reporting usage; never double-count occupancy against a pending late RPC.
        const useFinalOccupancyFallback =
          currentSegment === initialRpcSegment &&
          currentSegment.outstandingRpcs.size === 0 &&
          !usage &&
          segmentUsageUpdate != null
        const tokens = usage
          ? contextTokens(usage, segmentUsageUpdate)
          : useFinalOccupancyFallback
            ? contextTokens(undefined, segmentUsageUpdate)
            : { input: 0, output: 0, reasoning: 0, cache: { read: 0, write: 0 } }
        const cost = usageCost(usage, input.modelCost, segmentUsageUpdate)
        const fileBoundary = combineFileBoundary(
          didSteer && finalSteeredWithoutRollover ? unattributedSteers : [],
          end,
        )
        const publishFinalRefusal = () =>
          Effect.gen(function* () {
            currentSegment.refused = true
            currentSegment.provisionalTerminal = false
            invalidateSession(completedOwner.targetKey)
            completedOwner.retireAfterTurn = true
            if (completedOwner.activeTurns === 0) {
              yield* Effect.promise(() => remove(input.sessionID, completedOwner))
            }
            const error = contentFilterError(`${input.backend.name} refused the response`, undefined)
            yield* currentSegment.publisher.failAssistant(error)
            const refusalEvent = [
              SessionEvent.Step.Failed,
              {
                sessionID: input.sessionID,
                assistantMessageID: currentSegment.assistantMessageID,
                error,
                finish: "content-filter" as const,
                rawFinish: response.stopReason === "refusal" ? response.stopReason : "refusal",
                native: {
                  acpBackend: input.backend.id,
                  ...(recordedMessageId === undefined ? {} : { acpMessageId: recordedMessageId }),
                  usageReported: usage != null || useFinalOccupancyFallback,
                  ...(fileBoundary ? { acpFileBoundary: fileBoundary } : {}),
                  ...(publishedRetryRanges(currentSegment).length > 0
                    ? { acpFileRanges: publishedRetryRanges(currentSegment) }
                    : {}),
                  ...(currentSegment === initialSegment && lateRefreshedStart !== undefined
                    ? { acpStartSnapshot: lateRefreshedStart }
                    : {}),
                  ...(currentSegment === initialSegment && retryStartUnverified
                    ? { acpStartSnapshotUnverified: true }
                    : {}),
                },
                cost,
                tokens,
                snapshot: end,
                files,
              },
              {
                commit: () =>
                  Effect.gen(function* () {
                    yield* kv.remove(recoveryBaseKey)
                    const currentMapping = Schema.decodeUnknownOption(Mapping)(yield* kv.get(key))
                    if (
                      Option.isSome(currentMapping) &&
                      (currentMapping.value.targetKey !== undefined
                        ? currentMapping.value.targetKey === completedOwner.targetKey
                        : currentMapping.value.sessionId === peer.sessionId &&
                          (currentMapping.value.accountKey ?? undefined) === input.account?.key)
                    ) {
                      yield* kv.set(key, { sessionId: "", cursor: "" })
                    }
                    if (clearAttemptCommit) yield* clearAttemptCommit()
                    currentSegment.terminalPublished = true
                  }),
              },
            ] as const
            const unsentEvents = yield* unsentFailureEvents(
              false,
              `Mid-turn steer was not sent because ${input.backend.name} refused the response`,
            )
            // Commit P1's refusal, U2's explicit "not sent" disposition, and KV retirement in one transaction.
            if (unsentEvents.length === 2) {
              yield* bus.publishAll([refusalEvent, unsentEvents[0], unsentEvents[1]])
            } else {
              yield* bus.publishAll([refusalEvent])
            }
            if (rejectedSteers.length > 0) yield* settleRejectedSteers
            return yield* new StepFailedError({ error })
          })
        if (response.stopReason === "refusal" || currentSegment.refused) {
          return yield* publishFinalRefusal()
        }
        let recorded: SessionMessage.Info | undefined
        let checkpointPrefix: string | undefined
        if (didSteer || openSegments.length > 1) {
          const unsentIDs = new Set(resolvedUnsentIDs ?? [])
          const settledMessages = transcript(yield* store.context(input.sessionID, "local")).filter(
            (message) => !unsentIDs.has(message.id),
          )
          const settledLast = settledMessages.at(-1)
          const prefixMessages = settledMessages.slice(0, -1)
          const expectedPrefix = expectedEntries.slice(0, -1)
          const matchesExpectedPrefix =
            finalOrderReconcilable &&
            !finalSteeredWithoutRollover &&
            settledLast?.type === "assistant" &&
            settledLast.id === currentSegment.assistantMessageID &&
            expectedEntries.at(-1)?.id === currentSegment.assistantMessageID &&
            prefixMessages.length === expectedPrefix.length &&
            expectedPrefix.every((entry, index) => {
              const actual = prefixMessages[index]
              if (!actual || actual.id !== entry.id) return false
              const expectedHash = "hash" in entry ? entry.hash : entry.segment.finalHash
              return expectedHash !== undefined && fingerprint([actual]) === expectedHash
            })
          if (matchesExpectedPrefix && settledLast?.type === "assistant") {
            recorded = settledLast
            checkpointPrefix = fingerprint(prefixMessages)
          }
        } else {
          recorded = (yield* store.message(currentSegment.assistantMessageID))?.message
          checkpointPrefix = fingerprint([...effectivePrior, ...input.current])
        }
        if (currentSegment.refused) {
          return yield* publishFinalRefusal()
        }
        const canCheckpoint =
          !isOwnerInvalidated(completedOwner) &&
          recorded?.type === "assistant" &&
          checkpointPrefix !== undefined
        const endedOrRefused = yield* bus
          .publish(
            SessionEvent.Step.Ended,
            {
              sessionID: input.sessionID,
              assistantMessageID: currentSegment.assistantMessageID,
              finish: finishForStopReason(response.stopReason),
              rawFinish: response.stopReason,
              native: {
                acpBackend: input.backend.id,
                ...(recordedMessageId === undefined ? {} : { acpMessageId: recordedMessageId }),
                ...(fileBoundary ? { acpFileBoundary: fileBoundary } : {}),
                ...(publishedRetryRanges(currentSegment).length > 0
                  ? { acpFileRanges: publishedRetryRanges(currentSegment) }
                  : {}),
                ...(currentSegment === initialSegment && lateRefreshedStart !== undefined
                  ? { acpStartSnapshot: lateRefreshedStart }
                  : {}),
                ...(currentSegment === initialSegment && retryStartUnverified
                  ? { acpStartSnapshotUnverified: true }
                  : {}),
                acp:
                  canCheckpoint && recorded?.type === "assistant" && checkpointPrefix !== undefined
                    ? {
                        sessionId: peer.sessionId,
                        openCodeSessionID: input.sessionID,
                        legacy: peer.legacy ?? false,
                        cwd: input.cwd,
                        cursor: currentSegment.assistantMessageID,
                        prefix: checkpointPrefix,
                        reply: fingerprint(recorded.content),
                        ...(recordedMessageId === undefined ? {} : { messageId: recordedMessageId }),
                        ...(recordedMcp === undefined ? {} : { mcpInstructions: recordedMcp }),
                        ...(recordedRuntime === undefined ? {} : { runtimeInstructions: recordedRuntime }),
                        ...(recordedContext === undefined ? {} : { contextInstructions: recordedContext }),
                        ...(recordedInstructionsHash === undefined
                          ? {}
                          : { instructionsHash: recordedInstructionsHash }),
                        ...(completedOwner.launchKey === undefined
                          ? {}
                          : { launchKey: completedOwner.launchKey }),
                        ...(recordedInstructionsSent ? {} : { instructionsSent: false }),
                        ...(input.account?.key ? { accountKey: input.account.key } : {}),
                        agentMode: peer.selectAgent !== undefined,
                        ...(usageUpdate ? { contextSize: usageUpdate.size, contextUsed: usageUpdate.used } : {}),
                      }
                    : usageUpdate
                      ? { contextSize: usageUpdate.size, contextUsed: usageUpdate.used }
                      : undefined,
                // The existing terminal schema requires accounting counters. A peer that reports no
                // usage contributes nothing to accounting; the native marker distinguishes unknown.
                usageReported: usage != null || useFinalOccupancyFallback,
              },
              cost,
              tokens,
              snapshot: end,
              files,
            },
            {
              commit: () =>
                Effect.gen(function* () {
                  if (currentSegment.refused) return yield* new LateRefusalDuringEnd()
                  yield* kv.remove(recoveryBaseKey)
                  if (canCheckpoint && !isOwnerInvalidated(completedOwner)) {
                    yield* kv.set(key, {
                      targetKey: completedOwner.targetKey,
                      sessionId: peer.sessionId,
                      cursor: currentSegment.assistantMessageID,
                      ...(input.account?.key ? { accountKey: input.account.key } : {}),
                    })
                    clearPeerInvalidation(completedOwner)
                  } else {
                    yield* kv.set(key, { sessionId: "", cursor: "" })
                  }
                  if (clearAttemptCommit) yield* clearAttemptCommit()
                  if (currentSegment.refused) return yield* new LateRefusalDuringEnd()
                  if (canCheckpoint && isOwnerInvalidated(completedOwner)) {
                    yield* kv.set(key, { sessionId: "", cursor: "" })
                    if (currentSegment.refused) return yield* new LateRefusalDuringEnd()
                  }
                  currentSegment.terminalPublished = true
                  if (currentSegment.outstandingRpcs.size > 0) currentSegment.provisionalTerminal = true
                }),
            },
          )
          .pipe(
            Effect.as("ended" as const),
            Effect.catchTag("SessionAcpTurn.LateRefusalDuringEnd", () => Effect.succeed("refused" as const)),
          )
        if (endedOrRefused === "refused") {
          return yield* publishFinalRefusal()
        }
        if (rejectedSteers.length > 0) yield* settleRejectedSteers
        if (!canCheckpoint && (didSteer || openSegments.length > 1)) {
          if (completedOwner.activeTurns > 0) completedOwner.retireAfterTurn = true
          else yield* Effect.promise(() => remove(input.sessionID, completedOwner))
        }
        return {
          ...(resolvedUnsentIDs && resolvedUnsentIDs.length > 0 ? { unsentSteer: resolvedUnsentIDs } : {}),
          stopReason: response.stopReason,
          ...(permissionCorrections.length > 0 ? { corrections: [...permissionCorrections] } : {}),
        }
      }),
    )
  }, (effect, input) => withActive(input.sessionID, Effect.scoped(effect)))

  const compact = Effect.fn("SessionAcpTurn.compact")(function* (input: CompactInput) {
    if (input.backend.launchKey && input.launchContext === undefined) {
      throw new Error("ACP compaction requires the session launch context for managed backends")
    }
    const key = mappingKey(input.sessionID, input.backend.id)
    const recoveryBaseKey = resumeKey(input.sessionID, input.backend.id)
    const history = input.history.filter((message) => message.type !== "compaction" || message.status !== "running")
    const hasHistory = history.some(
      (message) =>
        message.type === "user" ||
        message.type === "assistant" ||
        (message.type === "compaction" && message.status === "completed"),
    )
    if (!hasHistory) {
      const error = { type: "compaction.unavailable" as const, message: "Nothing to compact yet" }
      if (input.reason === "manual") {
        yield* bus.publish(SessionEvent.Compaction.Failed, {
          sessionID: input.sessionID,
          reason: "manual",
          inputID: input.inputID,
          error,
        })
      }
      return { status: "failed" as const, error, recoverable: false as const }
    }
    const mapping = Schema.decodeUnknownOption(Mapping)(yield* kv.get(key))
    const externalBindingRaw = yield* kv.get(externalBindingKey(input.sessionID))
    const externalBindingDecoded = Schema.decodeUnknownOption(ExternalBinding)(externalBindingRaw)
    const externalTargetOwner = Option.isSome(externalBindingDecoded)
      ? yield* kv.get(
          externalTargetKey(
            externalBindingDecoded.value.backendID,
            canonicalPath(externalBindingDecoded.value.cwd),
            externalBindingDecoded.value.sessionId,
            externalBindingDecoded.value.accountKey,
            externalBindingDecoded.value.workspaceID,
          ),
        )
      : undefined
    const currentSession = yield* store.get(input.sessionID).pipe(Effect.orElseSucceed(() => undefined))
    const isExternalSession = currentSession?.metadata?.acpExternal !== undefined || externalBindingRaw !== undefined
    const revertPending =
      (yield* kv.get(revertKey(input.sessionID))) !== undefined &&
      (yield* kv.get(revertHandledKey(input.sessionID, input.backend.id))) === undefined
    const workspaceID = currentSession?.location.workspaceID ?? self.workspaceID
    const allowCwdChange = !isExternalSession
    const recovery = acceptMigratedCheckpoint(
      resumeCheckpoint(
        history,
        input.backend.id,
        input.cwd,
        input.sessionID,
        yield* kv.get(recoveryBaseKey),
        input.account?.key,
        { allowCwdChange },
      ),
      input,
      workspaceID,
      allowCwdChange,
    )
    const saved =
      recovery ??
      acceptMigratedCheckpoint(
        checkpoint(
          history,
          input.backend.id,
          input.cwd,
          input.sessionID,
          Option.getOrUndefined(mapping),
          input.account?.key,
          { allowCwdChange },
        ),
        input,
        workspaceID,
        allowCwdChange,
      )
    const savedForCompact = revertPending && !isExternalSession ? undefined : saved
    const context = yield* Effect.context<never>()
    const runEffect = Effect.runPromiseWith(context)
    const writes = orderedWrites()
    const enqueue = (effect: Effect.Effect<unknown>) => writes.enqueue(() => runEffect(effect))
    const hasPrevious = history.some((message) => message.type === "compaction" && message.status === "completed")
    const instruction = `${buildPrompt(hasPrevious, false)}\n\nDo not invoke any tools or modify any files. Output only the summary.`
    let task: Promise<{ text: string; response: Awaited<ReturnType<Peer["prompt"]>> }> | undefined
    let compactionUsage: Awaited<ReturnType<Peer["prompt"]>>["usage"]
    let compactionOwner: SessionOwner | undefined
    let compactionPrompt: Promise<Awaited<ReturnType<Peer["prompt"]>>> | undefined
    let compactionSummary = ""
    let compactionUsageUpdate: UsageSnapshot | undefined
    let compactionPromptWritten = false
    let compactionProduced = false

    return yield* Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* () {
        if (input.reason === "auto") {
          yield* bus.publish(SessionEvent.Compaction.Started, {
            sessionID: input.sessionID,
            reason: "auto",
          })
        }
        const result = yield* restore(
          Effect.tryPromise({
            try: (interrupt) => {
              const signal = AbortSignal.any([interrupt, writes.signal])
              let releaseExternalTarget: (() => void) | undefined
              task = (async () => {
                if (input.unavailable) throw new Error(input.unavailable)
                if (input.account?.unavailable) throw new Error(`Selected ${input.backend.name} account is unavailable`)
                if (revertPending && isExternalSession)
                  throw new Error(
                    `External ${input.backend.name} session cannot continue after reverted messages because the native session still contains them`,
                  )
                const startEpoch = input.accountEpoch ?? accountEpoch(input.backend.providerID)
                const verifyAccount = input.verifyAccount ? () => runEffect(input.verifyAccount!()) : undefined
                const external = resolveExternal({
                  sessionID: input.sessionID,
                  metadata: currentSession?.metadata?.acpExternal,
                  bindingRaw: externalBindingRaw,
                  targetOwner: externalTargetOwner,
                  backend: input.backend,
                  cwd: input.cwd,
                  workspaceID: currentSession?.location.workspaceID ?? self.workspaceID,
                  account: input.account,
                  saved: savedForCompact,
                })
                releaseExternalTarget = external
                  ? acquireExternalTarget(external, input.backend.name, input.sessionID)
                  : undefined
                const { owner, offset, launched } = await preparePeer({
                  workspaceID: currentSession?.location.workspaceID ?? self.workspaceID,
                  sessionID: input.sessionID,
                  backend: input.backend,
                  cwd: input.cwd,
                  modelID: input.modelID,
                  effort: input.effort,
                  account: input.account,
                  expectedEpoch: startEpoch,
                  verifyAccount,
                  saved: savedForCompact,
                  external,
                  signal,
                  agent: input.agent,
                  toolPolicy: input.toolPolicy,
                  launchContext: input.launchContext,
                })
                compactionOwner = owner
                if (revertPending) {
                  await runEffect(
                    Effect.all([
                      kv.remove(key),
                      kv.remove(recoveryBaseKey),
                      kv.set(revertHandledKey(input.sessionID, input.backend.id), true),
                    ]),
                  )
                }
                if (launched && owner.launch) {
                  const log = managedAgentLaunchLog({
                    sessionID: traceID(input.sessionID),
                    resumedExternal: external !== undefined,
                    launch: owner.launch,
                  })
                  await runEffect(Effect.logInfo(log.message, log.fields))
                }
                let stopListening: (() => void) | undefined
                try {
                  const peer = owner.peer
                  compactionSummary = ""
                  compactionUsageUpdate = undefined
                  compactionPromptWritten = false
                  compactionProduced = false
                  let publishedLength = 0
                  const publishSummary = (final: boolean) => {
                    if (publishedLength >= compactionSummary.length) return
                    if (detectQuotaBannerInText(input.backend, compactionSummary)) return
                    let text = compactionSummary.slice(publishedLength)
                    const marker = input.backend.noticePrefix?.[0]
                    if (!final && marker && input.backend.quotaBannerCandidate) {
                      let keepFrom = text.length
                      let index = text.indexOf(marker)
                      while (index >= 0) {
                        if (input.backend.quotaBannerCandidate(text.slice(index))) {
                          keepFrom = index
                          break
                        }
                        index = text.indexOf(marker, index + 1)
                      }
                      text = text.slice(0, keepFrom)
                    }
                    if (!text) return
                    publishedLength += text.length
                    enqueue(
                      bus.publish(SessionEvent.Compaction.Delta, {
                        sessionID: input.sessionID,
                        text,
                      }),
                    )
                  }
                  owner.client.requestPermission = cancelled
                  owner.client.createElicitation = cancelElicitation
                  owner.client.sessionUpdate = ({ sessionId, update }) => {
                    if (signal.aborted || sessionId !== peer.sessionId) return
                    if (update.sessionUpdate === "usage_update") {
                      if (!compactionPromptWritten || !compactionProduced) return
                      if (!Number.isFinite(update.used) || update.used < 0) return
                      compactionUsageUpdate = { used: update.used, size: update.size }
                      return
                    }
                    if (update.sessionUpdate !== "agent_message_chunk" && update.sessionUpdate !== "agent_thought_chunk")
                      return
                    if (update.content.type !== "text" || !update.content.text) return
                    compactionProduced = true
                    if (update.sessionUpdate !== "agent_message_chunk") return
                    compactionSummary += update.content.text
                    publishSummary(false)
                  }
                  stopListening = cancelOnAbort(peer, signal)
                  signal.throwIfAborted()
                  if (owner.closed || accountEpoch(input.backend.providerID) !== startEpoch) {
                    await remove(input.sessionID, owner)
                    throw new Error(`Active ${input.backend.name} account changed`)
                  }
                  if (verifyAccount) {
                    try {
                      await verifyAccount()
                    } catch (error) {
                      await remove(input.sessionID, owner)
                      throw error
                    }
                  }
                  const priorBlocks = external
                    ? []
                    : content(history.slice(offset), [], input.model, false, {
                        backendID: input.backend.id,
                      }).blocks
                  signal.throwIfAborted()
                  if (closing) throw new Error("Compaction interrupted")
                  if (owner.closed || accountEpoch(input.backend.providerID) !== startEpoch) {
                    throw new Error(`Active ${input.backend.name} account changed`)
                  }
                  // A failed request may already have run tools, even if the agent never streamed text.
                  const rpc = peer.prompt([...priorBlocks, { type: "text", text: instruction }], () => {
                    compactionPromptWritten = true
                  })
                  compactionPrompt = rpc
                  const response = await rpc
                  compactionPrompt = undefined
                  compactionUsage = response.usage
                  signal.throwIfAborted()
                  const quota = detectQuotaBannerInText(input.backend, compactionSummary)
                  if (quota)
                    throw new QuotaError(
                      typeof quota === "string" ? quota : quota.message,
                      typeof quota === "string" ? undefined : quota.retryAfterMs,
                    )
                  if (response.stopReason !== "end_turn")
                    throw new Error(`ACP compaction did not complete (${response.stopReason})`)
                  await writes.drain()
                  signal.throwIfAborted()
                  if (!compactionSummary.trim()) throw new Error("ACP compaction returned an empty summary")
                  publishSummary(true)
                  await writes.drain()
                  return { text: compactionSummary.trim(), response }
                } finally {
                  stopListening?.()
                  owner.client.sessionUpdate = () => {}
                  owner.client.createElicitation = cancelElicitation
                  owner.activeTurns = Math.max(0, owner.activeTurns - 1)
                }
              })().finally(() => releaseExternalTarget?.())
              return task.catch((cause) => {
                writes.signal.throwIfAborted()
                throw cause
              })
            },
            catch: (cause) => {
              if (cause instanceof QuotaError) return cause
              const detected =
                detectQuotaInError(input.backend, cause) ??
                detectQuotaBannerInText(input.backend, compactionSummary)
              if (detected) {
                const quota = quotaErrorText(detected)
                return new QuotaError(quota.message, quota.retryAfterMs)
              }
              return new Error(cause instanceof Error ? cause.message : String(cause))
            },
          }).pipe(
            Effect.timeoutOrElse({
              duration: COMPACT_MS,
              orElse: () => Effect.fail(new Error("ACP compaction timed out")),
            }),
          ),
        ).pipe(Effect.exit)
        const cancelledPrompt = compactionPrompt
        if (cancelledPrompt) {
          yield* Effect.promise(async () => {
            void compactionOwner?.peer.cancel().catch(() => {})
            const settled = await waitForSettled([cancelledPrompt], CANCEL_CONFIRM_MS)
            if (!settled && compactionOwner) await remove(input.sessionID, compactionOwner)
            await Promise.race([
              task?.catch(() => {}) ?? Promise.resolve(),
              new Promise<void>((resolve) => {
                const timer = setTimeout(resolve, CANCEL_CONFIRM_MS)
                timer.unref?.()
              }),
            ]).catch(() => {})
            await writes.drain().catch(() => {})
          })
        } else {
          yield* Effect.promise(async () => {
            await task?.catch(() => {})
            await writes.drain().catch(() => {})
          })
        }
        if (Exit.isFailure(result)) {
          if (Exit.hasInterrupts(result)) {
            const tokens = compactionUsage != null ? contextTokens(compactionUsage, undefined) : undefined
            const cost =
              compactionUsage != null
                ? usageCost(compactionUsage, input.modelCost, compactionUsageUpdate)
                : Money.USD.zero
            if (input.reason === "auto") {
              yield* bus.publish(SessionEvent.Compaction.Failed, {
                sessionID: input.sessionID,
                reason: "auto",
                error: { type: "aborted", message: "Compaction cancelled" },
                ...(tokens ? { cost, tokens } : {}),
              })
            }
            if (tokens) {
              yield* bus.publish(SessionEvent.UsageRecorded, {
                sessionID: input.sessionID,
                source: "compaction",
                cost,
                tokens,
              })
            }
            return yield* Effect.interrupt
          }
          const failure = Option.getOrUndefined(Cause.findErrorOption(result.cause))
          const quota = failure instanceof QuotaError ? failure : undefined
          if (
            quota?.retryAfterMs !== undefined &&
            input.backend.providerID === Provider.ID.antigravity &&
            input.account?.key &&
            !input.account.key.startsWith("config:")
          ) {
            const now = yield* Clock.currentTimeMillis
            yield* recordAntigravityQuotaCooldown(kv, {
              credentialID: input.account.key,
              retryAfterMs: quota.retryAfterMs,
              now,
            })
          }
          const recoverable =
            !isExternalSession && !writes.signal.aborted && !Cause.hasDies(result.cause) && !quota
          const error = quota
            ? {
                type: "provider.quota" as const,
                message: quota.message,
                ...(quota.retryAfterMs === undefined ? {} : { retryAfterMs: quota.retryAfterMs }),
              }
            : {
                type: "compaction.failed" as const,
                message: `${input.backend.name}: ${
                  failure instanceof Error
                    ? failure.message
                    : failure === undefined
                      ? Cause.pretty(result.cause)
                      : String(failure)
                }`,
              }
          const tokens = compactionUsage != null ? contextTokens(compactionUsage, undefined) : undefined
          const cost =
            compactionUsage != null
              ? usageCost(compactionUsage, input.modelCost, compactionUsageUpdate)
              : Money.USD.zero
          yield* bus.publish(SessionEvent.Compaction.Failed, {
            sessionID: input.sessionID,
            reason: input.reason,
            inputID: input.inputID,
            error,
            ...(tokens ? { cost, tokens } : {}),
          })
          if (tokens) {
            yield* bus.publish(SessionEvent.UsageRecorded, {
              sessionID: input.sessionID,
              source: "compaction",
              cost,
              tokens,
            })
          }
          return { status: "failed" as const, error, recoverable }
        }
        const tokens = contextTokens(result.value.response.usage, undefined)
        const cost = usageCost(result.value.response.usage, input.modelCost, compactionUsageUpdate)
        const lists = jobs
          ? {
              subagents: yield* SessionCompactionSubagents.collect(store, jobs, input.sessionID),
              background: yield* SessionCompactionBackground.collect(jobs, input.sessionID),
            }
          : {}
        const listed = Object.fromEntries(Object.entries(lists).filter(([, items]) => items.length > 0))
        const metadata = Object.keys(listed).length > 0 ? listed : undefined
        yield* bus.publish(
          SessionEvent.Compaction.Ended,
          {
            sessionID: input.sessionID,
            reason: input.reason,
            model: input.model,
            text: result.value.text,
            cost,
            tokens,
          },
          {
            metadata,
            commit: () =>
              Effect.gen(function* () {
                yield* kv.remove(key)
                yield* kv.remove(recoveryBaseKey)
              }),
          },
        )
        yield* Effect.promise(() => remove(input.sessionID))
        if (result.value.response.usage != null) {
          yield* bus.publish(SessionEvent.UsageRecorded, {
            sessionID: input.sessionID,
            source: "compaction",
            cost,
            tokens,
          })
        }
        return { status: "completed" as const }
      }),
    )
  }, (effect, input) => withActive(input.sessionID, Effect.scoped(effect)))

  const hasPeer = (sessionID: SessionSchema.ID) => {
    const owner = sessions.get(sessionID)
    return owner !== undefined && !owner.closed
  }

  const idlePeers = () => {
    const result: SessionSchema.ID[] = []
    for (const [id, owner] of sessions) {
      if (owner.closed || owner.retiring || (active.get(id) ?? 0) > 0) continue
      result.push(id)
    }
    return result
  }

  const retire = Effect.fn("SessionAcpTurn.retire")(function* (sessionID: SessionSchema.ID) {
    if ((active.get(sessionID) ?? 0) > 0) return
    const owner = sessions.get(sessionID)
    if (!owner || owner.closed || owner.retiring) return
    // Runs as the idle timer, so the caller does not wait for process exit and a new request cancels it.
    armIdle(sessionID, owner, 0)
  })

  const title = Effect.fn("SessionAcpTurn.title")(function* (input: TitleInput) {
    const generated = yield* generateTitle(input)
    if (!generated) return
    const expectedSequence = (yield* Bus.latestSequence(db, input.sessionID)) + 1
    const current = yield* store.get(input.sessionID)
    if (!current || !SessionTitle.isUntitled(current)) return
    const next =
      generated.length <= TITLE_MAX_LENGTH ? generated : `${TextBoundary.head(generated, TITLE_MAX_LENGTH - 3)}...`
    yield* bus
      .publish(
        SessionEvent.Renamed,
        { sessionID: input.sessionID, title: next },
        { commit: (sequence) => (sequence === expectedSequence ? Effect.void : Effect.fail(new TitleChanged())) },
      )
      .pipe(
        Effect.catchTag("SessionAcpTurn.TitleChanged", () => Effect.void),
        Effect.ignore,
      )
  })

  return {
    run,
    compact,
    title,
    hasPeer,
    idlePeers,
    retire,
    accountEpoch,
    resolveLaunchContext: (options: {
      readonly sessionID: SessionSchema.ID
      readonly agent: Agent.ID
      readonly toolPolicy?: PermissionPolicy.Policy
      readonly model: Model.Ref
      readonly backendID: string
      readonly messages: readonly SessionMessage.Info[]
    }) => resolveBridgeLaunch(options).pipe(Effect.map((resolved) => resolved.launchContext)),
  }
})
