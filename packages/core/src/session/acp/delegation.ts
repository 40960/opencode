export * as AcpDelegation from "./delegation.js"

import { StreamEvent, ToolFailure } from "@opencode/ai/effect"
import type { Tool as McpTool } from "@modelcontextprotocol/server"
import { Effect, Exit, Option, Schema } from "effect"
import { randomUUID } from "node:crypto"
import { Agent } from "../../agent.js"
import { Database } from "../../database/database.js"
import { Job } from "../../job.js"
import { Model } from "../../model.js"
import { Permission } from "../../permission.js"
import { Tool } from "../../tool.js"
import { SubagentTool } from "../../tool/plugin/subagent.js"
import { SessionInbox } from "../inbox.js"
import { SessionMessage } from "../message.js"
import { SessionModelRequest } from "../model-request.js"
import type { createStreamEventPublisher } from "../runner/publish-stream-event.js"
import { SessionSchema } from "../schema.js"
import { SessionStore } from "../store.js"
import { toSessionError } from "../to-session-error.js"
import { AcpBackend } from "./backend.js"

const spawn = Schema.Struct({
  agent: Schema.String.annotate({ description: "The OpenCode worker profile, e.g. worker." }),
  description: SubagentTool.Input.fields.description,
  prompt: SubagentTool.Input.fields.prompt,
  model: Schema.optionalKey(Schema.String).annotate({
    description: 'Optional native chat model override, as "providerID/modelID" or "providerID/modelID#variant".',
  }),
})
const followUp = Schema.Struct({
  sessionID: SessionSchema.ID,
  prompt: SubagentTool.Input.fields.prompt,
})
const result = Schema.Struct({
  sessionID: SessionSchema.ID,
  roundID: SessionMessage.ID,
  waitSeconds: Schema.optionalKey(Schema.Finite.check(Schema.isBetween({ minimum: 0, maximum: 20 }))),
})

function definition(name: string, description: string, schema: Schema.Top, readOnlyHint = false): McpTool {
  const doc = Schema.toJsonSchemaDocument(schema, { onExcessProperty: "error" })
  return {
    name,
    description,
    inputSchema: {
      ...doc.schema,
      type: "object",
      ...(Object.keys(doc.definitions).length ? { $defs: doc.definitions } : {}),
    },
    annotations: { readOnlyHint },
  }
}

export const tools: readonly McpTool[] = [
  definition(
    "delegate",
    "Start a native OpenCode worker in this session. Returns its sessionID and work roundID. Use delegation_result to retrieve the result.",
    spawn,
  ),
  definition(
    "follow_up",
    "Send instructions to an existing direct OpenCode child. A running child may join its current work round.",
    followUp,
  ),
  definition(
    "delegation_result",
    "Get a particular work round's result. Optionally wait up to 20 seconds. A pending result does not stop the child.",
    result,
    true,
  ),
  definition(
    "delegation_profiles",
    "List the OpenCode worker profiles available to this session.",
    Schema.Struct({}),
    true,
  ),
]

const reply = (value: Record<string, unknown>) => ({
  content: [{ type: "text" as const, text: JSON.stringify(value) }],
  structuredContent: value,
})

type Publisher = ReturnType<typeof createStreamEventPublisher>
export type Executor = Effect.Success<typeof make>

type Turn = {
  readonly parentID: SessionSchema.ID
  readonly agent: Agent.ID
  readonly assistantMessageID: SessionMessage.ID
  readonly tools: Tool.Snapshot
  readonly publisher: Publisher
  readonly onDecline: () => void
}

export const available = (snapshot: Tool.Snapshot) =>
  snapshot.definitions.some((definition) => definition.name === SubagentTool.name)

export const make = Effect.gen(function* () {
  const agents = yield* Agent.Service
  const store = yield* SessionStore.Service
  const models = yield* Model.Service
  const backends = yield* AcpBackend.Service
  const jobs = yield* Job.Service
  const db = (yield* Database.Service).db
  const readSpawn = Schema.decodeUnknownEffect(spawn, { onExcessProperty: "error" })
  const readFollowUp = Schema.decodeUnknownEffect(followUp, { onExcessProperty: "error" })
  const readResult = Schema.decodeUnknownEffect(result, { onExcessProperty: "error" })

  const validateChildModel = Effect.fnUntraced(function* (ref: Model.Ref | undefined) {
    if (!ref) return
    const model = yield* models.get(ref.providerID, ref.id)
    if (yield* backends.has(ref.providerID, undefined, model?.package))
      return yield* new ToolFailure({ message: "Cannot continue a child configured to use an ACP backend." })
  })

  const childOf = Effect.fnUntraced(function* (parentID: SessionSchema.ID, childID: SessionSchema.ID) {
    const child = yield* store.get(childID)
    if (child?.parentID !== parentID)
      return yield* new Tool.Error({ message: "Session is not a direct child of this OpenCode session." })
    return child
  })

  const getReport = Effect.fnUntraced(function* (
    parentID: SessionSchema.ID,
    childID: SessionSchema.ID,
    roundID: SessionMessage.ID,
  ) {
    // Native reporting moves from the inbox to the parent transcript. Read in that order so
    // promotion between reads cannot hide a completed result.
    const pending = yield* SessionInbox.find(db, roundID)
    const saved = pending ? undefined : yield* store.message(roundID)
    const notice =
      pending?.sessionID === parentID && pending.type === "synthetic"
        ? pending.payload
        : saved?.sessionID === parentID && saved.message.type === "synthetic"
          ? saved.message
          : undefined
    const metadata = notice?.metadata
    if (!notice || metadata?.source !== "subagent" || metadata.childID !== childID) return undefined
    return { status: metadata.state, report: notice.text }
  })

  const execute = Effect.fnUntraced(function* (turn: Turn, input: typeof SubagentTool.Input.Type) {
    const definition = turn.tools.definitions.find((item) => item.name === SubagentTool.name)
    if (!definition)
      return yield* new Tool.Error({ message: "Native delegation is unavailable to this OpenCode profile." })
    const call = StreamEvent.toolCall({ id: randomUUID(), name: definition.name, input })
    yield* turn.publisher.publish(call)
    const execution = turn.tools.execute({
      sessionID: turn.parentID,
      agent: turn.agent,
      messageID: turn.assistantMessageID,
      call,
      definitions: new Map([[definition.name, definition]]),
      progress: (metadata) => turn.publisher.progress(call.id, metadata),
    })
    const settled = yield* execution.pipe(
      Effect.provideService(SubagentTool.Delegation, true),
      Effect.provideService(SubagentTool.DelegatedModelValidator, validateChildModel),
      Effect.onExit((exit) => {
        if (Exit.isSuccess(exit)) return Effect.void
        const decline = SessionModelRequest.interactionDecline(exit.cause)
        const failure = Option.getOrUndefined(Exit.findErrorOption(exit))
        const declined = decline instanceof Permission.DeclinedError
        const settle = turn.publisher.failTool(
          call.id,
          declined
            ? { type: "aborted", message: "The user declined this tool call" }
            : Exit.hasInterrupts(exit)
              ? { type: "aborted", message: "OpenCode delegation was interrupted" }
              : failure
                ? toSessionError(failure)
                : { type: "tool.execution", message: "OpenCode delegation did not complete." },
          failure?.metadata,
        )
        return declined ? Effect.sync(turn.onDecline).pipe(Effect.andThen(settle)) : settle
      }),
    )
    yield* turn.publisher.toolExecution(call.id, definition.name, settled)
    const output = Schema.decodeUnknownOption(SubagentTool.Output)(settled.output)
    const roundID = Schema.decodeUnknownOption(SessionMessage.ID)(settled.metadata?.notificationID)
    if (Option.isNone(output) || Option.isNone(roundID))
      return yield* new Tool.Error({ message: "Native delegation did not return a child session and work round." })
    return reply({
      sessionID: output.value.sessionID,
      status: output.value.status,
      roundID: roundID.value,
    })
  })

  return Effect.fnUntraced(function* (turn: Turn, name: string, args: unknown) {
    if (!available(turn.tools))
      return yield* new Tool.Error({ message: "Native delegation is unavailable to this OpenCode profile." })
    switch (name) {
      case "delegation_profiles": {
        const parent = yield* store.get(turn.parentID)
        const agent = yield* agents.get(turn.agent)
        const policy = Permission.Policy.fromRules(agent?.permissions ?? [], parent?.permissions ?? [])
        const profiles = SubagentTool.visibleProfiles(yield* agents.list(), policy).map((profile) => ({
          id: profile.id,
          description: profile.description,
          model: profile.model,
        }))
        return reply({ profiles })
      }
      case "delegate": {
        const input = yield* readSpawn(args)
        const profile = yield* agents.resolve(input.agent)
        if (!profile || profile.hidden || profile.mode === "primary")
          return yield* new Tool.Error({
            message: "No such OpenCode worker profile. Use delegation_profiles to see available profiles.",
          })
        const fallback = input.model || profile.model ? undefined : yield* models.default()
        const ref = input.model
          ? yield* SubagentTool.resolveModelRef(models, input.model)
          : (profile.model ?? (fallback && Model.Ref.make({ providerID: fallback.providerID, id: fallback.id })))
        if (!ref)
          return yield* new Tool.Error({
            message: "Configure a native OpenCode worker model or specify one in the request.",
          })
        const model = yield* models.get(ref.providerID, ref.id)
        if (!model?.enabled || (yield* backends.has(ref.providerID, undefined, model.package)))
          return yield* new Tool.Error({
            message: "OpenCode workers need an available native chat model, not an ACP backend.",
          })
        return yield* execute(turn, {
          ...input,
          agent: profile.id,
          model: [ref.providerID + "/" + ref.id, ref.variant].filter(Boolean).join("#"),
        })
      }
      case "follow_up": {
        const input = yield* readFollowUp(args)
        const child = yield* childOf(turn.parentID, input.sessionID)
        if (!child.agent) return yield* new Tool.Error({ message: "The child has no OpenCode worker profile." })
        yield* validateChildModel(child.model)
        return yield* execute(turn, {
          ...input,
          agent: child.agent,
          description: child.title ?? "Continue OpenCode worker",
        })
      }
      case "delegation_result": {
        const input = yield* readResult(args)
        yield* childOf(turn.parentID, input.sessionID)
        const identity = { sessionID: input.sessionID, roundID: input.roundID }
        const wait = input.waitSeconds ?? 0
        if (wait > 0) yield* jobs.wait({ id: input.sessionID, notificationID: input.roundID, timeout: wait * 1_000 })

        // A persisted round can be between startup and recovery, or between settlement and delivery.
        // Read the report last because delivery saves it before removing the outbox row.
        const pending = yield* jobs.hasSubagentRound(turn.parentID, input.sessionID, input.roundID)
        const report = yield* getReport(turn.parentID, input.sessionID, input.roundID)
        if (report) return reply({ ...identity, ...report })
        if (pending) return reply({ ...identity, status: "pending" })
        return reply({ ...identity, status: "unavailable" })
      }
      default:
        return yield* new Tool.Error({ message: "Unknown OpenCode delegation operation." })
    }
  })
})
