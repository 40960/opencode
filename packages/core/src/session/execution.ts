export * as SessionExecution from "./execution.js"

import { Cause, Context, Effect, Exit, Layer, Option, Schema } from "effect"
import { Bus } from "../bus.js"
import { CodeModeJob } from "../codemode/job.js"
import { Database } from "../database/database.js"
import { KV } from "../kv.js"
import { KeyedMutex } from "../effect/keyed-mutex.js"
import { Job } from "../job.js"
import { Instance } from "../instance/service.js"
import { makeGlobalNode } from "@opencode/util/effect/app-node"
import { acquireTargetLease, type TargetLease, writerTarget } from "./acp/external.js"
import { ExternalBinding, externalBindingKey } from "./acp/mapping.js"
import type { SessionMessage } from "./message.js"
import { AcpLeaseBusy, PromptConflictError } from "./error.js"
import { SessionEvent } from "./event.js"
import { SessionInbox } from "./inbox.js"
import { SubagentReport } from "./execution/subagent-report.js"
import { SessionRunCoordinator } from "./run-coordinator.js"
import { SessionRunner } from "./runner/index.js"
import { SessionSchema } from "./schema.js"
import { SessionStore } from "./store.js"
import { SessionSynthetic } from "./synthetic.js"
import { toSessionError } from "./to-session-error.js"

type PromptTarget = ReturnType<typeof writerTarget> & { check: () => Effect.Effect<void, PromptConflictError> }

export interface Interface {
  /** Snapshot the route before prompt hooks can yield to a detach or rebind. */
  readonly promptTarget?: (
    session: SessionSchema.Info,
    messageID: SessionMessage.ID,
  ) => Effect.Effect<PromptTarget | undefined, PromptConflictError>
  /** Reserve an external target before publishing a prompt that wakes execution. */
  readonly withPromptLease?: <A, E>(
    session: SessionSchema.Info,
    messageID: SessionMessage.ID,
    expected: PromptTarget | undefined,
    admit: Effect.Effect<A, E>,
  ) => Effect.Effect<A, E | PromptConflictError>
  /** Snapshots active execution owned by this process. */
  readonly active: Effect.Effect<ReadonlySet<SessionSchema.ID>>
  /** Checks process-local ownership, including interruption cleanup and terminal settlement. */
  readonly isActive: (sessionID: SessionSchema.ID) => Effect.Effect<boolean>
  /**
   * Starts execution while idle or joins the active execution. `continued` picks up a turn a
   * restart interrupted, so queued prompts keep waiting until that turn ends.
   */
  readonly resume: (
    sessionID: SessionSchema.ID,
    options?: { readonly continued?: boolean },
  ) => Effect.Effect<void, SessionRunner.RunError>
  /** Registers newly recorded work. Repeated wakeups may coalesce. */
  readonly wake: (sessionID: SessionSchema.ID) => Effect.Effect<void>
  /**
   * Interrupt active work owned by this process. Idle interruption is a no-op. Resolves once
   * the interruption is accepted; cleanup settles asynchronously in the execution fiber.
   * Returns whether an active execution was interrupted. Compose with `awaitIdle` when
   * settlement matters.
   */
  readonly interrupt: (
    sessionID: SessionSchema.ID,
    options?: {
      readonly resume?: boolean
    },
  ) => Effect.Effect<boolean>
  /** Marks process teardown in progress before child resources close so in-flight turns settle as shutdown interruptions. */
  readonly beginShutdown?: Effect.Effect<void>
  /** Resolves once this process owns no active execution for the Session. Returns immediately when idle and never starts work. */
  readonly awaitIdle: (sessionID: SessionSchema.ID) => Effect.Effect<void>
}

/** Routes execution from a Session ID to its selected instance's runner. */
export class Service extends Context.Service<Service, Interface>()("@opencode/SessionExecution") {}

type InterruptReason = "user" | "shutdown"

export function terminal(exit: Exit.Exit<void, SessionRunner.RunError>, reason?: InterruptReason) {
  if (Exit.isSuccess(exit)) return { type: "succeeded" as const }
  if (Cause.hasInterrupts(exit.cause)) return { type: "interrupted" as const, reason: reason ?? "shutdown" }
  return { type: "failed" as const, error: toSessionError(Cause.squash(exit.cause)) }
}

/** Process-local execution: drains run in this process using the selected instance. */
export const layer = Layer.effect(
  Service,
  Effect.gen(function* () {
    const store = yield* SessionStore.Service
    const kv = yield* KV.Service
    const locks = KeyedMutex.makeUnsafe<SessionSchema.ID>()
    const pending = new Map<SessionSchema.ID, TargetLease>()
    yield* Effect.addFinalizer(() => Effect.forEach(pending.values(), (lease) => lease.release, { discard: true }))
    const instances = yield* Instance.Service
    const bus = yield* Bus.Service
    const jobs = yield* Job.Service
    const inbox = yield* SessionInbox.Service
    const scope = yield* Effect.scope
    const db = (yield* Database.Service).db
    const reportLifecycle = <A>(sessionID: SessionSchema.ID, effect: Effect.Effect<A>) =>
      effect.pipe(
        Effect.tapCause((cause) =>
          Cause.hasInterruptsOnly(cause)
            ? Effect.void
            : Effect.logError("Failed to publish Session execution lifecycle", cause).pipe(
                Effect.annotateLogs({ sessionID }),
              ),
        ),
        Effect.asVoid,
      )
    // The report coordinator is built first so the run coordinator's hooks can use it, while its
    // wake and draining dependencies bind late to the coordinator the hooks belong to.
    const holder: {
      coordinator?: SessionRunCoordinator.Coordinator<SessionSchema.ID, SessionRunner.RunError, InterruptReason>
    } = {}
    const wake = (sessionID: SessionSchema.ID) =>
      Effect.suspend(() => (holder.coordinator ? holder.coordinator.wake(sessionID) : Effect.void))
    const background = CodeModeJob.make(jobs, SessionSynthetic.make(store, inbox, wake), scope)
    const subagentReport = SubagentReport.make({
      store,
      jobs,
      inbox,
      wake,
      draining: Effect.suspend<ReadonlySet<SessionSchema.ID>, never, never>(() =>
        holder.coordinator ? holder.coordinator.draining : Effect.succeed(new Set<SessionSchema.ID>()),
      ),
    })
    // Why a Session's execution is being interrupted, read from the coordinator once it exists.
    let interruption: (sessionID: SessionSchema.ID) => InterruptReason | undefined = () => undefined
    let shuttingDown = false
    yield* Effect.addFinalizer(() =>
      Effect.sync(() => {
        shuttingDown = true
      }),
    )
    // Stops a running execution as a user's stop, retiring its doorbells without resuming steering.
    const stop = (sessionID: SessionSchema.ID, reason: InterruptReason) =>
      db
        .transaction(() =>
          Effect.gen(function* () {
            if (!(yield* coordinator.isActive(sessionID)) || coordinator.interruption(sessionID)) return false
            const period = subagentReport.current(sessionID)
            // A stop may race either publication, before the period is registered
            // or after it was consumed. Never retire a competing writer's wakes.
            const external = period?.external ?? (yield* SessionStore.hasExternalBinding(db, sessionID))
            if (!external || period?.lease) yield* SessionInbox.retireWakes(db, sessionID)
            return yield* coordinator.interrupt(sessionID, reason)
          }),
        )
        .pipe(Effect.orDie)
    const drain = Effect.fnUntraced(function* (
      sessionID: SessionSchema.ID,
      at: SessionRunner.Position,
      promotable: SessionInbox.Promotable,
    ): Effect.fn.Return<void, SessionRunner.RunError> {
      const session = yield* store.get(sessionID)
      if (!session) return yield* Effect.die(new Error(`Session not found: ${sessionID}`))
      const result = yield* SessionRunner.Service.use((runner) =>
        runner.drain({
          sessionID,
          execution: subagentReport.current(sessionID),
          at,
          promotable,
          interruption: () => interruption(sessionID) ?? (shuttingDown ? "shutdown" : undefined),
          stopReason: (reason) => stop(sessionID, reason),
          active: coordinator.active,
          wakeControl: Effect.suspend(() =>
            holder.coordinator ? holder.coordinator.wake(sessionID, "steer") : Effect.void,
          ),
        }),
      ).pipe(
        Effect.provideServiceEffect(CodeModeJob.Current, background),
        instances.provide(session),
        Effect.tapCause((cause) =>
          Cause.hasInterruptsOnly(cause)
            ? Effect.void
            : Effect.logError("Failed to drain Session", cause).pipe(Effect.annotateLogs({ sessionID })),
        ),
      )
      return yield* SessionRunner.DrainResult.$match(result, {
        Complete: () => Effect.void,
        Moved: (result) => drain(sessionID, result.at, promotable),
        Reloaded: (result) => drain(sessionID, result.at, promotable),
      })
    })
    const coordinator = yield* SessionRunCoordinator.make<SessionSchema.ID, SessionRunner.RunError, InterruptReason>({
      // Write-ahead claim: starting records the durable intent that a turn is in flight, in the same
      // transaction as the started event. Terminals release it — except shutdown interruption, which
      // preserves the claim so the next server start resumes the turn. A claim that survives with no
      // terminal is the signature of a process that died without teardown (crash, SIGKILL, eviction);
      // recovery is a property of the database, never of a shutdown hook that may not run.
      started: (sessionID) =>
        reportLifecycle(
          sessionID,
          Effect.gen(function* () {
            // Bind before the started publication yields to SQLite so a cancel arriving during
            // that window still matches this generation.
            const before = yield* jobs.currentGeneration(sessionID)
            const lease = yield* locks.withLock(sessionID)(Effect.sync(() => pending.get(sessionID)))
            let external = false
            const event = yield* bus.publish(
              SessionEvent.Execution.Started,
              { sessionID },
              {
                commit: (seq) =>
                  Effect.gen(function* () {
                    external = yield* store.claim(sessionID, seq, lease ? "adopt" : undefined)
                  }),
              },
            )
            const bound = before?.running ? before : yield* jobs.currentGeneration(sessionID)
            subagentReport.started(sessionID, {
              startedSeq: event.durable.seq,
              lease,
              external,
              boundGeneration: bound?.running ? bound.generation : undefined,
            })
            pending.delete(sessionID)
          }),
        ),
      drain: (sessionID, force, promotable, continued) =>
        drain(sessionID, continued ? { _tag: "Continue", step: 1 } : { _tag: "Fresh", forced: force }, promotable),
      // One terminal observation per busy period, covering every coalesced drain.
      settled: (sessionID, exit, reason) => {
        const period = subagentReport.current(sessionID)
        return reportLifecycle(
          sessionID,
          Effect.gen(function* () {
            const outcome = terminal(exit, reason)
            if (outcome.type === "interrupted" && outcome.reason === "shutdown") {
              subagentReport.clear(sessionID)
              // Shutdown keeps the claim and the running Job row for restart continuity.
              yield* bus.publish(SessionEvent.Execution.Interrupted, { sessionID, reason: "shutdown" })
              return
            }
            // Before winning the lease we can only retire our provisional claim.
            const external = period?.external ?? (yield* SessionStore.hasExternalBinding(db, sessionID))
            const busy = Exit.isFailure(exit) && Cause.squash(exit.cause) instanceof AcpLeaseBusy
            if ((external && !period?.lease) || busy) {
              subagentReport.clear(sessionID)
              yield* publishTerminal(bus, sessionID, outcome, () =>
                period ? store.releaseContended(sessionID, period.startedSeq) : Effect.void,
              )
              return
            }
            // Claim the Job generation before cancelling it so the settlement commit owns its outbox row.
            const settlement = yield* subagentReport.prepare(sessionID, outcome)
            if (outcome.type === "interrupted") yield* jobs.cancel(sessionID)
            yield* publishTerminal(bus, sessionID, outcome, settlement.commit)
            // Post-commit delivery is best effort: a retained outbox marker is recovered on the
            // next restart, and a delivery defect must not fail the settled hook.
            yield* settlement.deliver.pipe(
              Effect.ignoreCause({ log: "Error", message: "Subagent report delivery failed" }),
            )
          }),
        ).pipe(
          Effect.ensuring(
            locks.withLock(sessionID)(
              Effect.gen(function* () {
                const lease = period?.lease ?? pending.get(sessionID)
                pending.delete(sessionID)
                if (lease) yield* lease.release
              }),
            ),
          ),
        )
      },
      idle: (sessionID) =>
        bus.publish(SessionRunner.ExecutionIdle, { sessionID }, { global: true }).pipe(Effect.asVoid),
    })
    holder.coordinator = coordinator

    interruption = coordinator.interruption
    const promptTarget = Effect.fnUntraced(function* (session: SessionSchema.Info, messageID: SessionMessage.ID) {
      const raw = yield* kv.get(externalBindingKey(session.id))
      if (raw === undefined && session.metadata?.acpExternal === undefined) return
      const changed = () => new PromptConflictError({ sessionID: session.id, messageID, reason: "acp_changed" })
      const binding = Schema.decodeUnknownOption(ExternalBinding)(raw)
      if (Option.isNone(binding)) return yield* changed()
      const route = writerTarget(kv, session.id, binding.value)
      const check = Effect.fnUntraced(function* () {
        if (!(yield* route.validate)) return yield* changed()
      })
      return { ...route, check }
    })
    return Service.of({
      promptTarget,
      withPromptLease: (session, messageID, expected, admit) =>
        locks.withLock(session.id)(
          Effect.gen(function* () {
            const sessionID = session.id
            const busy = () => new PromptConflictError({ sessionID, messageID, reason: "acp_busy" })
            // An initially ordinary session may have become external during preparation.
            const route = expected ?? (yield* promptTarget(session, messageID))
            if (!route) return yield* admit
            yield* route.check()
            if (shuttingDown) return yield* busy()
            const { target, validate } = route
            const held = pending.get(sessionID) ?? subagentReport.current(sessionID)?.lease
            if (held) {
              if (held.target !== target || !(yield* held.owned)) return yield* busy()
              return yield* admit
            }
            if (yield* coordinator.isActive(sessionID)) return yield* busy()
            // Reserve before the inbox event becomes visible. The started hook takes
            // over this exact lease; settlement releases it after the terminal commit.
            const lease = yield* acquireTargetLease(db, target, busy, { validate, adopt: Effect.void })
            pending.set(sessionID, lease)
            return yield* admit.pipe(
              Effect.onError(() => {
                pending.delete(sessionID)
                return lease.release
              }),
            )
          }),
        ),
      active: coordinator.active,
      isActive: coordinator.isActive,
      interrupt: (sessionID, options) =>
        Effect.gen(function* () {
          // The user stops pending doorbells along with the current execution. Serialize
          // their retirement with report acknowledgement; later notices get fresh wakes.
          const interrupted = yield* stop(sessionID, "user")
          if (!options?.resume) return interrupted
          // Resume steering input and between-turn control work from the interrupted
          // intent. Queued next-turn prompts stay parked: a steer-scoped drain never
          // promotes them, and a control item behind a queued prompt waits its turn.
          // Interruption acknowledges before cleanup settles, so this wake usually lands
          // on the stopping execution's doorbell and starts the successor at settle.
          // Reading the inbox concurrently with the dying drain is safe: delivery consumes
          // rows inside uninterruptible publications, so a steer row is either still
          // promotable here or was fully delivered and needs no resumption.
          const next = yield* SessionInbox.boundary(db, sessionID, "control")
          if (next._tag === "Control" || next._tag === "Promote") yield* coordinator.wake(sessionID, "steer")
          return interrupted
        }),
      resume: coordinator.run,
      wake: coordinator.wake,
      beginShutdown: Effect.sync(() => {
        shuttingDown = true
      }),
      awaitIdle: coordinator.awaitIdle,
    })
  }),
)

/** Publishes the terminal event with the settlement's atomic commit. */
function publishTerminal(
  bus: Bus.Interface,
  sessionID: SessionSchema.ID,
  outcome: ReturnType<typeof terminal>,
  commit: (seq: number) => Effect.Effect<void>,
) {
  if (outcome.type === "succeeded") return bus.publish(SessionEvent.Execution.Succeeded, { sessionID }, { commit })
  if (outcome.type === "interrupted") {
    return bus.publish(SessionEvent.Execution.Interrupted, { sessionID, reason: outcome.reason }, { commit })
  }
  return bus.publish(SessionEvent.Execution.Failed, { sessionID, error: outcome.error }, { commit })
}

export const node = makeGlobalNode({
  service: Service,
  layer,
  deps: [SessionStore.node, KV.node, Instance.node, Bus.node, Database.node, Job.node, SessionInbox.node],
})

/** Low-level compatibility layer for callers that only need durable Session recording. */
export const noopLayer = Layer.succeed(
  Service,
  Service.of({
    active: Effect.succeed(new Set()),
    isActive: () => Effect.succeed(false),
    resume: () => Effect.void,
    wake: () => Effect.void,
    interrupt: () => Effect.succeed(false),
    beginShutdown: Effect.void,
    awaitIdle: () => Effect.void,
  }),
)
