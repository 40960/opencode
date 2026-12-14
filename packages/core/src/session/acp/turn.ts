export * as SessionAcpTurn from "./turn.js"

import type { Client } from "@agentclientprotocol/sdk"
import { Agent } from "../../agent.js"
import { Config } from "../../config.js"
import { Money } from "@opencode/schema/money"
import type { Model } from "@opencode/schema/model"
import { Tool } from "../../tool.js"
import { Cause, Clock, Effect, Exit, Option, Schema, Stream } from "effect"
import { createHash } from "node:crypto"
import { TextBoundary } from "@opencode/util/text-boundary"
import { Bus } from "../../bus.js"
import { Credential } from "../../credential.js"
import { Database } from "../../database/database.js"
import { Snapshot } from "../../snapshot.js"
import { buildPrompt } from "../compaction.js"
import { SessionEvent } from "../event.js"
import { StepFailedError } from "../error.js"
import { SessionMessage } from "../message.js"
import { contentFilterError } from "../to-session-error.js"
import { SessionTitle } from "../title.js"
import { createStreamEventPublisher } from "../runner/publish-stream-event.js"
import type { SessionSchema } from "../schema.js"
import { KV } from "../../kv.js"
import { SessionStore } from "../store.js"
import { SubagentDepth } from "../subagent-depth.js"
import type { AcpBackend, Peer } from "./backend.js"
import { orderedWrites } from "./writes.js"
import { canonicalPath } from "#acp-connection"
import { checkpoint, content, fingerprint, runtimeInstructions } from "./history.js"
import {
  ExternalBinding,
  ExternalMetadata,
  externalBindingKey,
  externalTargetKey,
  Mapping,
  mappingKey,
  pendingKey,
} from "./mapping.js"
import { removeTargetIfOwned } from "./external.js"
import { cancelled, output } from "./output.js"
import { SessionAcpPermission } from "./permission.js"
import { Location } from "../../location.js"
import { LocationServiceMap } from "../../location-service-map.js"
import type { PermissionPolicy } from "../../permission/policy.js"
import { ToolOutput } from "../../tool-output.js"
import { AcpToolBridge } from "./bridge.js"
import { SubagentTool } from "../../tool/plugin/subagent.js"
import { McpInstructions } from "../../mcp/instructions.js"
import { generateTitle } from "./title.js"

export { generateTitle } from "./title.js"

type Input = {
  readonly backend: AcpBackend.Descriptor
  readonly cwd: string
  readonly sessionID: SessionSchema.ID
  readonly agent: Agent.ID
  readonly model: Model.Ref
  readonly modelID?: string
  readonly account?: AcpBackend.Account
  readonly prior: readonly SessionMessage.Info[]
  readonly current: readonly SessionMessage.Info[]
  readonly instructions?: string
  readonly agentInstructions?: string
  readonly agentSystem?: string
  readonly toolPolicy?: PermissionPolicy.Policy
  readonly unavailable?: string
  readonly onContextLimit?: (size: number) => Effect.Effect<void>
  readonly interruption?: () => "user" | "shutdown" | undefined
}

type CompactInput = {
  readonly backend: AcpBackend.Descriptor
  readonly cwd: string
  readonly sessionID: SessionSchema.ID
  readonly model: Model.Ref
  readonly modelID?: string
  readonly account?: AcpBackend.Account
  readonly history: readonly SessionMessage.Info[]
  readonly reason: "manual" | "auto"
  readonly inputID?: SessionMessage.ID
  readonly unavailable?: string
}

type UsageSnapshot = { readonly used: number; readonly size: number }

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
const causeMessage = (cause: Cause.Cause<string>) =>
  Option.getOrElse(Cause.findErrorOption(cause), () => Cause.pretty(cause))

const stopReasons = new Set(["end_turn", "max_tokens", "max_turn_requests", "refusal", "cancelled"])

// Only a turn in progress produces these. Setup also sends config, command and mode updates,
// so those are not evidence that the agent has started the prompt.
const turnOutput = new Set(["agent_message_chunk", "agent_thought_chunk", "tool_call", "tool_call_update", "plan"])

function cancelOnAbort(peer: Peer, signal: AbortSignal) {
  let kill: ReturnType<typeof setTimeout> | undefined
  const abort = () => {
    void peer.cancel().catch(() => {})
    kill = setTimeout(() => void peer.close().catch(() => {}), 1_000)
  }
  signal.addEventListener("abort", abort, { once: true })
  return () => {
    signal.removeEventListener("abort", abort)
    clearTimeout(kill)
  }
}

// API callers can supply arbitrary Session and Message IDs. Keep the usual IDs readable
// without letting an unconstrained ID become a payload in the trace.
const traceID = (id: string) =>
  /^(?:ses|msg)_[a-f0-9]{12}[A-Za-z0-9]{14}$/.test(id) ? id : `sha256:${createHash("sha256").update(id).digest("hex")}`

const invalidSession = (error: unknown) =>
  error instanceof Error &&
  /session.*(?:not found|expired|invalid|unknown|closed|does not exist)|(?:unknown|invalid|no such) session|acp agent exited|connection closed/i.test(
    error.message,
  )

class TitleChanged extends Schema.TaggedError<TitleChanged>()("SessionAcpTurn.TitleChanged", {}) {}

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
  const store = yield* SessionStore.Service
  const kv = yield* KV.Service
  const toolRegistry = yield* Effect.serviceOption(Tool.Service)
  const agentRegistry = yield* Effect.serviceOption(Agent.Service)
  const configService = yield* Effect.serviceOption(Config.Service)
  const mcpInstructionsService = yield* Effect.serviceOption(McpInstructions.Service)
  const toolOutput = yield* Effect.serviceOption(ToolOutput.Service)
  const location = yield* Location.Service
  const self = LocationServiceMap.canonical(
    Location.Ref.make({ directory: location.directory, workspaceID: location.workspaceID }),
  )
  type SessionOwner = {
    cwd: string
    backendID: string
    providerID: string
    accountKey?: string
    peer: Peer
    client: Client
    bridge?: AcpToolBridge.Instance
    routingOffered: boolean
    commands: () => ReadonlySet<string> | undefined
    closed: boolean
    closing?: Promise<void>
    retiring?: boolean
    idle?: ReturnType<typeof setTimeout>
  }
  const sessions = new Map<SessionSchema.ID, SessionOwner>()
  const active = new Map<SessionSchema.ID, number>()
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
      if (sessions.get(id) === owner) sessions.delete(id)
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
  const preparePeer = async (options: {
    sessionID: SessionSchema.ID
    backend: AcpBackend.Descriptor
    cwd: string
    modelID?: string
    account?: AcpBackend.Account
    saved: ReturnType<typeof checkpoint>
    external?: ExternalBinding
    signal: AbortSignal
    bridgeSelection?: AcpToolBridge.Selection
    matchBridge?: boolean
    agent?: Agent.ID
    toolPolicy?: PermissionPolicy.Policy
  }) => {
    const {
      sessionID,
      backend,
      cwd,
      modelID,
      account,
      saved,
      external,
      signal,
      bridgeSelection,
      matchBridge,
      agent,
      toolPolicy,
    } = options
    const strict = external !== undefined
    const targetSessionId = saved?.value.sessionId ?? external?.sessionId
    let owner = sessions.get(sessionID)
    if (owner && (owner.closed || owner.backendID !== backend.id || owner.accountKey !== account?.key)) {
      await remove(sessionID, owner)
      owner = undefined
    }
    if (owner && (!targetSessionId || owner.cwd !== cwd || owner.peer.sessionId !== targetSessionId)) {
      await remove(sessionID, owner)
      owner = undefined
    }
    if (owner && matchBridge && owner.bridge?.fingerprint !== bridgeSelection?.fingerprint) {
      await remove(sessionID, owner)
      owner = undefined
    }
    const client: Client = { requestPermission: cancelled, sessionUpdate: () => {} }
    const open = async (resume?: { sessionId: string; legacy?: boolean }) => {
      signal.throwIfAborted()
      const bridge = bridgeSelection ? await AcpToolBridge.start(bridgeSelection, backend.bridgeToolMeta) : undefined
      const instructions = bridge && AcpToolBridge.routingInstructions(bridge.toolNames)
      const systemPromptMeta = backend.systemPromptMeta
      let metadataSent = false
      let advertisedCommands: { sessionId: string; names: ReadonlySet<string> } | undefined
      let peer: Peer
      try {
        peer = await backend.connect(
          backend.command,
          cwd,
          {
            requestPermission: (request) => client.requestPermission(request),
            sessionUpdate: (event) => {
              if (event.update.sessionUpdate === "available_commands_update" && (!peer || peer.sessionId === event.sessionId))
                advertisedCommands = {
                  sessionId: event.sessionId,
                  names: new Set(event.update.availableCommands.map((command) => command.name)),
                }
              return client.sessionUpdate(event)
            },
          },
          AbortSignal.any([signal, AbortSignal.timeout(SETUP_MS)]),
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
        )
      } catch (error) {
        await bridge?.close()
        throw error
      }
      const routingOffered = metadataSent && !!bridge && peer.mcpServers.includes(bridge.name)
      const entry = {
        cwd,
        backendID: backend.id,
        providerID: backend.providerID,
        accountKey: account?.key,
        peer,
        client,
        bridge,
        routingOffered,
        commands: () => advertisedCommands?.sessionId === peer.sessionId ? advertisedCommands.names : undefined,
        closed: false,
      }
      sessions.set(sessionID, entry)
      void peer.closed
        .then(() => {
          entry.closed = true
          return remove(sessionID, entry)
        })
        .catch(() => {})
      return entry
    }
    let offset = saved?.offset ?? 0
    const resumeTarget = saved ? saved.value : external ? { sessionId: external.sessionId } : undefined
    const rebuild = () => {
      signal.throwIfAborted()
      // Restoration has not sent a prompt or enabled tools, so rebuilding is safe.
      offset = 0
      return open()
    }
    const restorePeer = async () => {
      let restored: Awaited<ReturnType<typeof open>>
      try {
        restored = await open(resumeTarget)
      } catch (error) {
        if (strict) throw error
        return rebuild()
      }
      // A checkpoint from a mode-capable session cannot continue on a peer that lost its mode selector.
      if (saved?.value.agentMode === true && restored.peer.selectAgent === undefined) {
        await remove(sessionID, restored)
        if (strict) throw new Error("ACP agent lost mode selection support for resumed session")
        return rebuild()
      }
      return restored
    }
    const bounded = async (peer: Peer, action: () => Promise<void>, timeout: string) => {
      signal.throwIfAborted()
      const limit = AbortSignal.any([signal, AbortSignal.timeout(SETUP_MS)])
      let onAbort: (() => void) | undefined
      try {
        await Promise.race([
          action(),
          new Promise<never>((_, reject) => {
            onAbort = () => {
              if (signal.aborted) {
                void peer.close().catch(() => {})
                reject(signal.reason)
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
      signal.throwIfAborted()
      if (modelID !== undefined) {
        await bounded(
          peer,
          async () => {
            if (!peer.select) throw new Error("ACP agent does not provide model selection")
            await peer.select(modelID)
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
    if (!owner) owner = resumeTarget ? await restorePeer() : await open()
    clearTimeout(owner.idle)
    owner.idle = undefined
    owner.retiring = false
    try {
      await configure(owner.peer)
    } catch (error) {
      if ((!offset && !strict) || !invalidSession(error) || signal.aborted) throw error
      // The saved ACP session may have outlived this process. Reconnect first, and only
      // rebuild from OpenCode history when the peer no longer knows the session (never for strict external sessions).
      await remove(sessionID, owner)
      owner = await restorePeer()
      try {
        await configure(owner.peer)
      } catch (again) {
        if (strict || !offset || !invalidSession(again) || signal.aborted) throw again
        await remove(sessionID, owner)
        owner = await open()
        offset = 0
        await configure(owner.peer)
      }
    }
    return { owner, offset }
  }
  const clearExternalReverseTarget = Effect.fnUntraced(function* (sessionID: string) {
    const binding = Schema.decodeUnknownOption(ExternalBinding)(yield* kv.get(externalBindingKey(sessionID)))
    if (Option.isNone(binding)) return
    const targetKey = externalTargetKey(
      binding.value.backendID,
      canonicalPath(binding.value.cwd),
      binding.value.sessionId,
      binding.value.accountKey,
      binding.value.workspaceID,
    )
    yield* removeTargetIfOwned(targetKey, sessionID)
  })
  const clearExternalBinding = Effect.fnUntraced(function* (sessionID: string) {
    yield* clearExternalReverseTarget(sessionID)
    yield* kv.remove(externalBindingKey(sessionID))
  })
  yield* Effect.addFinalizer(() => {
    closing = true
    return Effect.promise(() => Promise.all([...sessions.keys()].map((id) => remove(id))))
  })
  yield* bus.subscribe([SessionEvent.Deleted, SessionEvent.Moved]).pipe(
    Stream.runForEach((event) => {
      if (event.type === "session.moved") {
        const destination = LocationServiceMap.canonical(event.data.location)
        if (destination.directory === self.directory && destination.workspaceID === self.workspaceID) return Effect.void
        // Reverse-index ownership on move is maintained synchronously by SessionProjector;
        // here we only close any live peer bound to the old location.
        return Effect.promise(() => remove(event.data.sessionID))
      }
      return Effect.promise(() => remove(event.data.sessionID)).pipe(
        Effect.andThen(clearExternalBinding(event.data.sessionID)),
      )
    }),
    Effect.forkScoped({ startImmediately: true }),
  )
  yield* bus.subscribe(Credential.Event.Switched).pipe(
    Stream.runForEach((event) => {
      const targets = [...sessions.entries()].filter(([, owner]) => owner.providerID === event.data.integrationID)
      if (!targets.length) return Effect.void
      return Effect.promise(() => Promise.all(targets.map(([id, owner]) => remove(id, owner)))).pipe(Effect.asVoid)
    }),
    Effect.forkScoped({ startImmediately: true }),
  )
  const run = Effect.fn("SessionAcpTurn.run")(function* (input: Input) {
    const assistantMessageID = SessionMessage.ID.create()
    const started = yield* Clock.currentTimeMillis
    const start = yield* snapshots.capture()
    const publisher = createStreamEventPublisher(bus, {
      ...input,
      assistantMessageID,
      started,
      metadataKey: input.backend.providerID,
      assistantMetadata: { acpBackend: input.backend.id },
      pendingSnapshot: Effect.succeed(start),
      fragmentScope: yield* Effect.scope,
    })
    const key = mappingKey(input.sessionID, input.backend.id)
    const pending = pendingKey(input.sessionID)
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
    const saved = checkpoint(
      input.prior,
      input.backend.id,
      input.cwd,
      input.sessionID,
      Option.getOrUndefined(mapping),
      input.account?.key,
    )
    const selected = Option.isSome(agentRegistry) ? yield* agentRegistry.value.resolve(input.agent) : undefined
    const currentSession = yield* store.get(input.sessionID).pipe(Effect.orElseSucceed(() => undefined))
    const subagentLimitReached =
      currentSession !== undefined && Option.isSome(configService)
        ? (yield* SubagentDepth.reached(currentSession, store, configService.value).pipe(
            Effect.orElseSucceed(() => undefined),
          )) !== undefined
        : currentSession?.parentID !== undefined
    const subagents =
      selected && Option.isSome(agentRegistry) && !subagentLimitReached
        ? SubagentTool.availableSubagents(yield* agentRegistry.value.list(), selected)
        : undefined
    const bridgeSelection = Option.isSome(toolRegistry)
      ? yield* AcpToolBridge.select(toolRegistry.value, input.toolPolicy, subagents)
      : undefined
    const mcpInstructions =
      bridgeSelection && Option.isSome(mcpInstructionsService)
        ? yield* mcpInstructionsService.value.render({
            definitions: bridgeSelection.definitions,
            codeModeCatalog: bridgeSelection.snapshot.codeModeCatalog,
          })
        : undefined
    const context = yield* Effect.context<never>()
    const runEffect = Effect.runPromiseWith(context)
    const trace =
      process.env.OPENCODE_ACP_TRACE === "1"
        ? (stage: string, metadata?: Record<string, unknown>) =>
            Effect.runSyncWith(context)(
              Effect.logInfo("ACP prompt trace", {
                sessionID: traceID(input.sessionID),
                assistantMessageID,
                stage,
                ...metadata,
              }),
            )
        : undefined
    const writes = orderedWrites()
    const enqueue = (effect: Effect.Effect<unknown>) => writes.enqueue(() => runEffect(effect))
    let task:
      | Promise<{
          peer: Peer
          response: Awaited<ReturnType<Peer["prompt"]>>
          usageUpdate?: UsageSnapshot
          mcpInstructions?: string
          runtimeInstructions?: string
        }>
      | undefined
    let produced = false
    let assistantStarted = false

    return yield* Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* () {
        const result = yield* restore(
          Effect.tryPromise({
            try: (interrupt) => {
              // Interactive ACP turns run multi-step tool loops and wait on user permissions, so they have
              // no wall-clock cap; user cancellation and child-process exit remain the terminal bounds.
              const signal = AbortSignal.any([interrupt, writes.signal])
              let releaseExternalTarget: (() => void) | undefined
              task = (async () => {
                if (input.unavailable) throw new Error(input.unavailable)
                const external = resolveExternal({
                  sessionID: input.sessionID,
                  metadata: currentSession?.metadata?.acpExternal,
                  bindingRaw: externalBindingRaw,
                  targetOwner: externalTargetOwner,
                  backend: input.backend,
                  cwd: input.cwd,
                  workspaceID: currentSession?.location.workspaceID ?? self.workspaceID,
                  account: input.account,
                  saved,
                })
                releaseExternalTarget = external
                  ? acquireExternalTarget(external, input.backend.name, input.sessionID)
                  : undefined
                const tools = await input.backend.loadTools()
                signal.throwIfAborted()
                const { owner: selectedOwner, offset } = await preparePeer({
                  sessionID: input.sessionID,
                  backend: input.backend,
                  cwd: input.cwd,
                  modelID: input.modelID,
                  account: input.account,
                  saved,
                  external,
                  signal,
                  bridgeSelection,
                  matchBridge: true,
                  agent: input.agent,
                  toolPolicy: input.toolPolicy,
                })
                const peer = selectedOwner.peer
                const offered = selectedOwner.bridge && peer.mcpServers.includes(selectedOwner.bridge.name)
                const current = offered ? mcpInstructions : undefined
                const recordedMcp = current === undefined ? undefined : fingerprint([current])
                const sendMcp =
                  current !== undefined && (offset === 0 || saved?.value.mcpInstructions !== recordedMcp)
                    ? current
                    : current === undefined && offset > 0 && saved?.value.mcpInstructions !== undefined
                      ? McpInstructions.REMOVED
                      : undefined
                const runtime = runtimeInstructions({
                  bridgeName: offered ? selectedOwner.bridge?.name : undefined,
                  bridgeTools: offered ? selectedOwner.bridge?.toolNames : undefined,
                  routingOffered: selectedOwner.routingOffered,
                  subagentLimitReached,
                })
                const runtimeHash = fingerprint([runtime])
                const priorRuntimeHash = offset === 0 ? undefined : saved?.value.runtimeInstructions
                // An external ACP session already owns its conversation history; never replay local JSON
                // history into it after an interrupted turn or cold resume.
                const promptPrior = external ? [] : input.prior.slice(offset)
                const prompt = content(promptPrior, input.current, input.model, peer.image, {
                  backendID: input.backend.id,
                  runtimeInstructions: runtimeHash !== priorRuntimeHash ? runtime : undefined,
                  instructions: offset === 0 ? input.instructions : undefined,
                  mcpInstructions: sendMcp,
                  agent: { id: input.agent, instructions: input.agentInstructions, system: input.agentSystem },
                  commands: selectedOwner.commands(),
                })
                signal.throwIfAborted()
                if (closing || input.interruption?.() === "shutdown") throw new Error("ACP turn interrupted")
                // Write the durable assistant marker, retire the previous checkpoint, and clear the
                // pending-input marker right before dispatch: a shutdown or crash before this cutoff
                // leaves the prior checkpoint and pending marker intact for safe boot recovery, while
                // any failure after this cutoff never auto-replays an external agent turn.
                await runEffect(
                  Effect.uninterruptible(
                    Effect.gen(function* () {
                      yield* publisher.startAssistant()
                      yield* kv.set(key, { sessionId: "", cursor: "" })
                      yield* kv.remove(pending)
                    }),
                  ),
                )
                assistantStarted = true
                const reported = new Set<string>()
                let usageUpdate: UsageSnapshot | undefined
                let dispatched = false
                const permissionLifetime = new AbortController()
                const permissionSignal = AbortSignal.any([signal, permissionLifetime.signal])
                const pendingPermissions = new Set<ReturnType<Client["requestPermission"]>>()
                const turn = output(
                  tools,
                  (event) => enqueue(publisher.publish(event)),
                  async (request, tool, id, signal) => {
                    await writes.drain()
                    if (request.action === "bridge")
                      return (
                        selectedOwner.bridge?.name === request.server &&
                        selectedOwner.peer.mcpServers.includes(request.server) &&
                        selectedOwner.bridge.toolNames.has(request.tool)
                      )
                    if (
                      request.action === "shell" &&
                      selectedOwner.routingOffered &&
                      selectedOwner.bridge?.toolNames.has("shell") &&
                      selectedOwner.bridge.listed() &&
                      tools.fromSubagent?.(tool) !== true
                    )
                      return false
                    return runEffect(
                      authorize(
                        request,
                        tool,
                        input.backend.id,
                        {
                          sessionID: input.sessionID,
                          agent: input.agent,
                          messageID: assistantMessageID,
                          id: Tool.CallID.make(id),
                        },
                        input.cwd,
                      ),
                      { signal },
                    ).catch(() => false)
                  },
                  (id, update, toolInput) =>
                    enqueue(
                      publisher.progress(id, {
                        title: update.title ?? null,
                        acpStatus: update.status ?? null,
                        ...(toolInput && Object.keys(toolInput).length > 0 ? { acpInput: toolInput } : {}),
                      }),
                    ),
                  permissionSignal,
                  {
                    cwd: input.cwd,
                    fail: (id, _name, result) =>
                      enqueue(
                        publisher.failTool(id, { type: "tool.execution", message: result.text }, result.metadata),
                      ),
                    complete: (id, name, result) => {
                      enqueue(
                        publisher.toolExecution(id, name, {
                          content: [{ type: "text", text: result.text }],
                          ...(result.metadata ? { metadata: result.metadata } : {}),
                        }),
                      )
                    },
                  },
                )
                selectedOwner.client.sessionUpdate = ({ sessionId, update }) => {
                  if (sessionId !== peer.sessionId) return
                  const kind = update.sessionUpdate
                  if (kind === "usage_update") {
                    // ACP attaches no model or request to usage_update, so a setup or resume
                    // notification that trails the prompt write cannot be told apart from this
                    // turn's own occupancy. Accept one only once the agent produced this turn.
                    if (!dispatched || !produced) return
                    usageUpdate = { used: update.used, size: update.size }
                    return
                  }
                  if (dispatched && turnOutput.has(kind)) produced = true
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
                  turn.update(update)
                }
                selectedOwner.client.requestPermission = (request) => {
                  if (request.sessionId !== peer.sessionId) return cancelled()
                  if (dispatched) produced = true
                  if (trace && !reported.has("permission")) {
                    reported.add("permission")
                    trace("peer.permission")
                  }
                  const pending = turn.permission(request)
                  pendingPermissions.add(pending)
                  return pending.finally(() => pendingPermissions.delete(pending))
                }
                const stopListening = cancelOnAbort(peer, signal)
                if (selectedOwner.bridge && bridgeSelection) {
                  const bridge = selectedOwner.bridge
                  selectedOwner.bridge.bind({
                    signal,
                    execute: async (name, args, callSignal) => {
                      const claimed = turn.claimBridge(bridge.name, name, args)
                      const outcome = await runEffect(
                        bridgeSelection.snapshot
                          .execute({
                            sessionID: input.sessionID,
                            agent: input.agent,
                            messageID: assistantMessageID,
                            bridged: true,
                            call: {
                              type: "tool-call",
                              id: Tool.CallID.make(claimed ?? `acp_bridge_${crypto.randomUUID()}`),
                              name,
                              input: args,
                            },
                            definitions: bridgeSelection.byName,
                          })
                          .pipe(
                            Effect.flatMap((outcome) =>
                              Option.isSome(toolOutput) ? toolOutput.value.truncate(outcome) : Effect.succeed(outcome),
                            ),
                          ),
                        { signal: callSignal },
                      )
                      if (claimed) turn.bridgeResult(claimed, outcome.metadata)
                      return outcome
                    },
                  })
                }
                try {
                  signal.throwIfAborted()
                  if (trace) {
                    const current = prompt.blocks.slice(prompt.currentOffset)
                    trace("prompt.assembled", {
                      messageIDs: prompt.userMessageIDs.map(traceID),
                      historyMessages: promptPrior.length,
                      currentTextBlocks: current.filter((part) => part.type === "text").length,
                      imageBlocks: current.filter((part) => part.type === "image").length,
                    })
                  }
                  const response = await peer
                    .prompt(prompt.blocks, () => {
                      dispatched = true
                      trace?.("prompt.written")
                    })
                    .finally(() => selectedOwner.bridge?.unbind())
                  trace?.("peer.response", {
                    stopReason: stopReasons.has(response.stopReason) ? response.stopReason : "unknown",
                    usageReported: response.usage != null,
                  })
                  signal.throwIfAborted()
                  if (response.stopReason === "cancelled") throw new Error("ACP agent cancelled the turn")
                  turn.end()
                  await writes.drain()
                  return {
                    peer,
                    response,
                    usageUpdate,
                    mcpInstructions: recordedMcp,
                    runtimeInstructions: prompt.runtimeInstructionsSent ? runtimeHash : priorRuntimeHash,
                  }
                } finally {
                  stopListening()
                  selectedOwner.bridge?.unbind()
                  selectedOwner.client.requestPermission = cancelled
                  selectedOwner.client.sessionUpdate = () => {}
                  turn.end()
                  permissionLifetime.abort()
                  await Promise.allSettled(pendingPermissions)
                  armIdle(input.sessionID, selectedOwner)
                }
              })().finally(() => releaseExternalTarget?.())
              return task.catch((cause) => {
                writes.signal.throwIfAborted()
                throw cause
              })
            },
            catch: (cause) => (cause instanceof Error ? cause.message : String(cause)),
          }),
        ).pipe(Effect.exit)
        const shuttingDown =
          closing ||
          input.interruption?.() === "shutdown" ||
          (Exit.hasInterrupts(result) && input.interruption?.() !== "user")
        const aborted = Exit.hasInterrupts(result) || shuttingDown
        if (Exit.isFailure(result)) {
          trace?.(aborted ? "interrupted" : "failed")
          yield* Effect.promise(async () => {
            await task?.catch(() => {})
            await remove(input.sessionID)
            await writes.drain().catch(() => {})
          })
        }
        if (Exit.isFailure(result) && shuttingDown && !assistantStarted) {
          // Server shutdown arrived before the prompt was written to the peer: leave no failed
          // assistant message and keep the claim/checkpoint so startup recovery can dispatch it.
          return yield* Effect.interrupt
        }
        yield* publisher.flush()
        if (Exit.isSuccess(result) || produced) yield* publisher.streamed()
        const end = yield* snapshots.capture()
        const files =
          start && end
            ? start === end
              ? []
              : yield* snapshots.files({ from: start, to: end }).pipe(Effect.orElseSucceed(() => undefined))
            : undefined
        if (Exit.isFailure(result)) {
          if (!assistantStarted) {
            yield* publisher.startAssistant()
            yield* kv.remove(pending)
          }
          const error = aborted
            ? ({ type: "aborted", message: "ACP turn interrupted" } as const)
            : ({ type: "unknown", message: `${input.backend.name}: ${causeMessage(result.cause)}` } as const)
          yield* publisher.failUnsettledTools(error)
          yield* publisher.failAssistant(error)
          yield* publisher.publishStepFailure({ native: { acpBackend: input.backend.id }, snapshot: end, files })
          if (aborted) return yield* Effect.interrupt
          return yield* new StepFailedError({ error })
        }
        const {
          peer,
          response,
          usageUpdate,
          mcpInstructions: recordedMcp,
          runtimeInstructions: recordedRuntime,
        } = result.value
        yield* publisher.failUnsettledTools({
          type: "tool.result-missing",
          message: "ACP tool returned no terminal update",
        })
        if (usageUpdate && usageUpdate.size > 0 && input.onContextLimit) yield* input.onContextLimit(usageUpdate.size)
        const usage = response.usage
        const tokens = contextTokens(usage, usageUpdate)
        if (response.stopReason === "refusal") {
          yield* Effect.promise(() => remove(input.sessionID))
          const error = contentFilterError(`${input.backend.name} refused the response`, undefined)
          yield* publisher.failAssistant(error)
          yield* bus.publish(SessionEvent.Step.Failed, {
            sessionID: input.sessionID,
            assistantMessageID,
            error,
            finish: "content-filter",
            rawFinish: response.stopReason,
            native: {
              acpBackend: input.backend.id,
              usageReported: usage != null || usageUpdate != null,
            },
            cost: Money.USD.zero,
            tokens,
            snapshot: end,
            files,
          })
          return yield* new StepFailedError({ error })
        }
        yield* kv.set(key, {
          sessionId: peer.sessionId,
          cursor: assistantMessageID,
          ...(input.account?.key ? { accountKey: input.account.key } : {}),
        })
        const recorded = (yield* store.message(assistantMessageID))?.message
        yield* bus.publish(SessionEvent.Step.Ended, {
          sessionID: input.sessionID,
          assistantMessageID,
          finish: response.stopReason === "end_turn" ? "stop" : "length",
          rawFinish: response.stopReason,
          native: {
            acpBackend: input.backend.id,
            acp:
              recorded?.type === "assistant"
                ? {
                    sessionId: peer.sessionId,
                    openCodeSessionID: input.sessionID,
                    legacy: peer.legacy ?? false,
                    cwd: input.cwd,
                    cursor: assistantMessageID,
                    prefix: fingerprint([...input.prior, ...input.current]),
                    reply: fingerprint(recorded.content),
                    ...(recordedMcp === undefined ? {} : { mcpInstructions: recordedMcp }),
                    ...(recordedRuntime === undefined ? {} : { runtimeInstructions: recordedRuntime }),
                    ...(input.account?.key ? { accountKey: input.account.key } : {}),
                    agentMode: peer.selectAgent !== undefined,
                    ...(usageUpdate ? { contextSize: usageUpdate.size, contextUsed: usageUpdate.used } : {}),
                  }
                : undefined,
            // The existing terminal schema requires accounting counters. A peer that reports no
            // usage contributes nothing to accounting; the native marker distinguishes unknown.
            usageReported: usage != null || usageUpdate != null,
          },
          cost: Money.USD.zero,
          tokens,
          snapshot: end,
          files,
        })
      }),
    )
  }, (effect, input) => withActive(input.sessionID, Effect.scoped(effect)))

  const compact = Effect.fn("SessionAcpTurn.compact")(function* (input: CompactInput) {
    const key = mappingKey(input.sessionID, input.backend.id)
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
    const saved = checkpoint(
      history,
      input.backend.id,
      input.cwd,
      input.sessionID,
      Option.getOrUndefined(mapping),
      input.account?.key,
    )
    const context = yield* Effect.context<never>()
    const runEffect = Effect.runPromiseWith(context)
    const writes = orderedWrites()
    const enqueue = (effect: Effect.Effect<unknown>) => writes.enqueue(() => runEffect(effect))
    const hasPrevious = history.some((message) => message.type === "compaction" && message.status === "completed")
    const instruction = `${buildPrompt(hasPrevious, false, false)}\n\nDo not invoke any tools or modify any files. Output only the summary.`
    let task: Promise<{ text: string; response: Awaited<ReturnType<Peer["prompt"]>> }> | undefined
    let compactionUsage: Awaited<ReturnType<Peer["prompt"]>>["usage"]

    return yield* Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* () {
        if (input.reason === "auto") {
          yield* bus.publish(SessionEvent.Compaction.Started, {
            sessionID: input.sessionID,
            reason: "auto",
          })
        }
        if (!input.unavailable) yield* kv.set(key, { sessionId: "", cursor: "" })
        const result = yield* restore(
          Effect.tryPromise({
            try: (interrupt) => {
              const signal = AbortSignal.any([interrupt, writes.signal])
              let releaseExternalTarget: (() => void) | undefined
              task = (async () => {
                if (input.unavailable) throw new Error(input.unavailable)
                const external = resolveExternal({
                  sessionID: input.sessionID,
                  metadata: currentSession?.metadata?.acpExternal,
                  bindingRaw: externalBindingRaw,
                  targetOwner: externalTargetOwner,
                  backend: input.backend,
                  cwd: input.cwd,
                  workspaceID: currentSession?.location.workspaceID ?? self.workspaceID,
                  account: input.account,
                  saved,
                })
                releaseExternalTarget = external
                  ? acquireExternalTarget(external, input.backend.name, input.sessionID)
                  : undefined
                const { owner, offset } = await preparePeer({
                  sessionID: input.sessionID,
                  backend: input.backend,
                  cwd: input.cwd,
                  modelID: input.modelID,
                  account: input.account,
                  saved,
                  external,
                  signal,
                })
                const peer = owner.peer
                let summary = ""
                owner.client.requestPermission = cancelled
                owner.client.sessionUpdate = ({ sessionId, update }) => {
                  if (signal.aborted || sessionId !== peer.sessionId) return
                  if (update.sessionUpdate !== "agent_message_chunk") return
                  if (update.content.type !== "text" || !update.content.text) return
                  summary += update.content.text
                  enqueue(
                    bus.publish(SessionEvent.Compaction.Delta, {
                      sessionID: input.sessionID,
                      text: update.content.text,
                    }),
                  )
                }
                const stopListening = cancelOnAbort(peer, signal)
                try {
                  signal.throwIfAborted()
                  const priorBlocks = external
                    ? []
                    : content(history.slice(offset), [], input.model, false, {
                        backendID: input.backend.id,
                      }).blocks
                  // A failed request may already have run tools, even if the agent never streamed text.
                  const response = await peer.prompt([...priorBlocks, { type: "text", text: instruction }])
                  compactionUsage = response.usage
                  signal.throwIfAborted()
                  if (response.stopReason !== "end_turn")
                    throw new Error(`ACP compaction did not complete (${response.stopReason})`)
                  await writes.drain()
                  signal.throwIfAborted()
                  if (!summary.trim()) throw new Error("ACP compaction returned an empty summary")
                  const error = input.backend.detectOutputError?.(summary)
                  if (error) throw new Error(error)
                  return { text: summary.trim(), response }
                } finally {
                  stopListening()
                  owner.client.sessionUpdate = () => {}
                }
              })().finally(() => releaseExternalTarget?.())
              return task.catch((cause) => {
                writes.signal.throwIfAborted()
                throw cause
              })
            },
            catch: (cause) => (cause instanceof Error ? cause.message : String(cause)),
          }).pipe(
            Effect.timeoutOrElse({ duration: COMPACT_MS, orElse: () => Effect.fail("ACP compaction timed out") }),
          ),
        ).pipe(Effect.exit)
        yield* Effect.promise(async () => {
          await task?.catch(() => {})
          await remove(input.sessionID)
          await writes.drain().catch(() => {})
        })
        if (Exit.isFailure(result)) {
          if (Exit.hasInterrupts(result)) {
            if (input.reason === "auto") {
              yield* bus.publish(SessionEvent.Compaction.Failed, {
                sessionID: input.sessionID,
                reason: "auto",
                error: { type: "aborted", message: "Compaction cancelled" },
              })
            }
            return yield* Effect.interrupt
          }
          const recoverable = !isExternalSession && !writes.signal.aborted && !Cause.hasDies(result.cause)
          const error = {
            type: "compaction.failed" as const,
            message: `${input.backend.name}: ${causeMessage(result.cause)}`,
          }
          const tokens = compactionUsage != null ? contextTokens(compactionUsage, undefined) : undefined
          yield* bus.publish(SessionEvent.Compaction.Failed, {
            sessionID: input.sessionID,
            reason: input.reason,
            inputID: input.inputID,
            error,
            ...(tokens ? { cost: Money.USD.zero, tokens } : {}),
          })
          if (tokens) {
            yield* bus.publish(SessionEvent.UsageRecorded, {
              sessionID: input.sessionID,
              source: "compaction",
              cost: Money.USD.zero,
              tokens,
            })
          }
          return { status: "failed" as const, error, recoverable }
        }
        const tokens = contextTokens(result.value.response.usage, undefined)
        yield* bus.publish(SessionEvent.Compaction.Ended, {
          sessionID: input.sessionID,
          reason: input.reason,
          model: input.model,
          text: result.value.text,
          cost: Money.USD.zero,
          tokens,
        })
        if (result.value.response.usage != null) {
          yield* bus.publish(SessionEvent.UsageRecorded, {
            sessionID: input.sessionID,
            source: "compaction",
            cost: Money.USD.zero,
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

  return { run, compact, title, hasPeer, idlePeers, retire }
})
