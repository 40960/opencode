import { describe, expect } from "bun:test"
import fs from "node:fs/promises"
import path from "node:path"
import { Message } from "@opencode/ai/effect"
import { Agent } from "@opencode/core/agent"
import { Config } from "@opencode/core/config"
import { Database } from "@opencode/core/database/database"
import { Location } from "@opencode/core/location"
import { Project } from "@opencode/core/project"
import { ProjectTable } from "@opencode/core/project/sql"
import { Permission } from "@opencode/core/permission"
import { Plugin } from "@opencode/core/plugin"
import { PluginHooks } from "@opencode/core/plugin/hooks"
import { PluginHost } from "@opencode/core/plugin/host"
import { Provider } from "@opencode/core/provider"
import { Session } from "@opencode/core/session"
import { SessionExecution } from "@opencode/core/session/execution"
import { SessionInbox } from "@opencode/core/session/inbox"
import { Tool } from "@opencode/core/tool"
import { CrossSessionTools } from "@opencode/core/tool/plugin/cross-session"
import { Document, Info } from "@opencode/schema/config"
import { ConfigExperimental } from "@opencode/schema/config/experimental"
import { Model } from "@opencode/schema/model"
import { AbsolutePath } from "@opencode/schema/schema"
import { Effect } from "effect"
import { tmpdirScoped } from "./fixture/tmpdir"
import { testEffect } from "./lib/effect"
import { permissionLayer } from "./lib/permission"
import { executeTool, toolIdentity } from "./lib/tool"
import { makePluginTestLayer } from "./plugin/fixture"

const it = testEffect(
  makePluginTestLayer(undefined, undefined, [SessionExecution.node.replace(SessionExecution.noopLayer)]),
)

const symlinkState = { assertions: [] as Permission.AssertInput[], deny: undefined as string | undefined }
const seedSymlinkProject = Effect.gen(function* () {
  const location = yield* Location.Service
  const db = (yield* Database.Service).db
  yield* db
    .insert(ProjectTable)
    .values({
      id: Project.ID.global,
      worktree: location.directory,
      sandboxes: [],
      time_created: 1,
      time_updated: 1,
    })
    .onConflictDoUpdate({ target: ProjectTable.id, set: { worktree: location.directory } })
    .run()
    .pipe(Effect.orDie)
})

const symlinkIt = testEffect(
  makePluginTestLayer(
    permissionLayer({
      assert: (input) =>
        Effect.sync(() => void symlinkState.assertions.push(input)).pipe(
          Effect.andThen(
            symlinkState.deny === input.action
              ? Effect.fail(
                  new Permission.BlockedError({ rules: [], permission: input.action, resources: input.resources }),
                )
              : Effect.void,
          ),
        ),
    }),
    undefined,
    [SessionExecution.node.replace(SessionExecution.noopLayer)],
  ),
)

const setup = Effect.gen(function* () {
  const agents = yield* Agent.Service
  const location = yield* Location.Service
  const sessions = yield* Session.Service
  const registry = yield* Tool.Service
  const ref = Location.Ref.make({ directory: location.directory })
  yield* CrossSessionTools.Plugin.effect(yield* PluginHost.make(yield* Plugin.Service, "test"))
  yield* agents.transform((editor) => editor.update(Agent.defaultID, (agent) => void (agent.mode = "primary")))
  const root = () => sessions.create({ location: ref })
  const child = (parentID: Session.ID) => sessions.create({ parentID })
  // Runs a Code Mode call from `sessionID` and returns its result, or the error message it threw.
  const run = (sessionID: Session.ID, code: string) =>
    executeTool(registry, {
      sessionID,
      ...toolIdentity,
      call: {
        type: "tool-call",
        id: "call-cross-session",
        name: "execute",
        input: { code: `try { return await ${code} } catch (error) { return error.message }` },
      },
    }).pipe(
      Effect.map(
        (result) =>
          (result.status === "completed" ? result.content : undefined)
            ?.map((part) => (part.type === "text" ? part.text : ""))
            .join("") ?? "",
      ),
    )
  return { ref, root, child, run }
})

describe("cross-session tools", () => {
  it.effect("create delivers its prompt with the calling session as the origin", () =>
    Effect.gen(function* () {
      const { ref, root, run } = yield* setup
      const db = (yield* Database.Service).db
      const caller = yield* root()
      const created = JSON.parse(yield* run(caller.id, `tools.opencode.session.create({ prompt: "hi" })`))
      expect(created.directory).toBe(ref.directory)
      expect(yield* SessionInbox.list(db, created.sessionID)).toMatchObject([
        { payload: { metadata: { [CrossSessionTools.originKey]: { sessionID: caller.id } } } },
      ])
    }),
  )

  it.effect("create refuses an agent that can't run a session", () =>
    Effect.gen(function* () {
      const { root, run } = yield* setup
      const caller = yield* root()
      expect(yield* run(caller.id, `tools.opencode.session.create({ agent: "compaction" })`)).toContain(
        "Agent compaction can't run a session.",
      )
    }),
  )

  it.effect("prompt delivers to the caller itself and to a subagent", () =>
    Effect.gen(function* () {
      const { root, child, run } = yield* setup
      const db = (yield* Database.Service).db
      const caller = yield* root()
      const subagent = yield* child(caller.id)
      const prompt = (to: Session.ID) =>
        run(caller.id, `tools.opencode.session.prompt({ sessionID: "${to}", text: "hi" })`)
      expect(JSON.parse(yield* prompt(caller.id))).toEqual({ delivered: true })
      expect(yield* SessionInbox.list(db, caller.id)).toMatchObject([
        { payload: { metadata: { [CrossSessionTools.originKey]: { sessionID: caller.id } } } },
      ])
      expect(JSON.parse(yield* prompt(subagent.id))).toEqual({ delivered: true })
    }),
  )

  it.effect("prompt from a subagent reaches its parent and another top-level session", () =>
    Effect.gen(function* () {
      const { root, child, run } = yield* setup
      const parent = yield* root()
      const other = yield* root()
      const subagent = yield* child(parent.id)
      const prompt = (to: Session.ID) =>
        run(subagent.id, `tools.opencode.session.prompt({ sessionID: "${to}", text: "hi" })`)
      // An automation's subagent run reports to no one, so prompting its parent is how it sends results back.
      expect(JSON.parse(yield* prompt(parent.id))).toEqual({ delivered: true })
      expect(JSON.parse(yield* prompt(other.id))).toEqual({ delivered: true })
    }),
  )

  it.effect("refuses a subagent caller at the subagent depth limit", () =>
    Effect.gen(function* () {
      const { ref, root, child, run } = yield* setup
      const config = yield* Config.Test
      const subagent = yield* child((yield* root()).id)
      const nested = yield* child(subagent.id)
      const create = (id: Session.ID) => run(id, `tools.opencode.session.create({})`)
      expect(JSON.parse(yield* create(subagent.id))).toMatchObject({ directory: ref.directory })
      expect(yield* create(nested.id)).toContain(
        "Subagent depth limit reached (2), so this session can't reach other sessions.",
      )
      yield* config.setEntries([
        new Document({
          type: "document",
          info: new Info({ experimental: new ConfigExperimental.Info({ subagent_depth: 1 }) }),
        }),
      ])
      expect(yield* create(subagent.id)).toContain(
        "Subagent depth limit reached (1), so this session can't reach other sessions.",
      )
    }),
  )

  symlinkIt.live("asks external_directory for session create through symlinks escaping the project, even to missing targets", () =>
    Effect.gen(function* () {
      yield* seedSymlinkProject
      const { ref, root, run } = yield* setup
      const outside = (yield* tmpdirScoped()).path
      const outsideReal = yield* Effect.promise(() => fs.realpath(outside))
      yield* Effect.promise(() => fs.mkdir(path.join(outside, "existing"), { recursive: true }))
      yield* Effect.promise(() => fs.symlink(path.join(outside, "existing"), path.join(ref.directory, "escape")))
      yield* Effect.promise(() =>
        fs.symlink(path.join(outside, "missing"), path.join(ref.directory, "escape-missing")),
      )
      const sessions = yield* Session.Service
      const caller = yield* root()
      const before = (yield* sessions.list({})).data.length
      symlinkState.assertions.length = 0
      symlinkState.deny = "external_directory"
      const existing = yield* run(caller.id, 'tools.opencode.session.create({ directory: "escape" })')
      expect(existing).toContain("Permission denied: external_directory")
      const external = symlinkState.assertions.filter((input) => input.action === "external_directory")
      expect(external).toHaveLength(1)
      expect(external[0]!.resources.some((resource) => resource.startsWith(outsideReal))).toBe(true)
      expect((yield* sessions.list({})).data).toHaveLength(before)

      symlinkState.assertions.length = 0
      const missing = yield* run(caller.id, 'tools.opencode.session.create({ directory: "escape-missing" })')
      expect(missing).toContain("Permission denied: external_directory")
      expect(missing).not.toContain("does not exist")
      expect(symlinkState.assertions.some((input) => input.action === "external_directory")).toBe(true)
      expect((yield* sessions.list({})).data).toHaveLength(before)
      symlinkState.deny = undefined
    }),
  )

  symlinkIt.live("does not ask external_directory for session create through a project-internal symlink", () =>
    Effect.gen(function* () {
      yield* seedSymlinkProject
      const { ref, root, run } = yield* setup
      const target = path.join(ref.directory, "real-target")
      yield* Effect.promise(() => fs.mkdir(target, { recursive: true }))
      yield* Effect.promise(() => fs.symlink(target, path.join(ref.directory, "internal-link")))
      const realTarget = yield* Effect.promise(() => fs.realpath(target))
      const caller = yield* root()
      symlinkState.assertions.length = 0
      symlinkState.deny = undefined
      const created = JSON.parse(yield* run(caller.id, 'tools.opencode.session.create({ directory: "internal-link" })'))
      expect(symlinkState.assertions.some((input) => input.action === "external_directory")).toBe(false)
      expect(symlinkState.assertions.some((input) => input.action === "opencode_session_create")).toBe(true)
      expect(created.directory).toBe(AbsolutePath.make(realTarget))
    }),
  )

  symlinkIt.live("does not ask external_directory when the session base and destination are symlinked aliases of the project", () =>
    Effect.gen(function* () {
      yield* seedSymlinkProject
      const { ref, run } = yield* setup
      const sub = path.join(ref.directory, "sub")
      yield* Effect.promise(() => fs.mkdir(sub, { recursive: true }))
      const alias = path.join(path.dirname(ref.directory), `${path.basename(ref.directory)}-alias`)
      yield* Effect.promise(() => fs.symlink(ref.directory, alias))
      const realSub = yield* Effect.promise(() => fs.realpath(sub))
      const sessions = yield* Session.Service
      const session = yield* sessions.create({ location: Location.Ref.make({ directory: AbsolutePath.make(alias) }) })
      symlinkState.assertions.length = 0
      symlinkState.deny = undefined
      const created = JSON.parse(yield* run(session.id, 'tools.opencode.session.create({ directory: "sub" })'))
      expect(symlinkState.assertions.some((input) => input.action === "external_directory")).toBe(false)
      expect(created.directory).toBe(AbsolutePath.make(realSub))
    }),
  )

  it.effect("puts the origin notice before a prompt from another session", () =>
    Effect.gen(function* () {
      const { root } = yield* setup
      const hooks = yield* PluginHooks.Service
      const caller = yield* root()
      const event = {
        sessionID: caller.id,
        agent: Agent.defaultID,
        model: Model.Ref.make({ providerID: Provider.ID.make("test"), id: Model.ID.make("test") }),
        system: [],
        messages: [
          {
            ...Message.user("hi"),
            metadata: { [CrossSessionTools.originKey]: { sessionID: Session.ID.make("ses_sender") } },
          },
        ],
        tools: {},
        options: {},
      }
      yield* hooks.trigger("session", "context", event)
      expect(event.messages.map((message) => message.content)).toMatchObject([
        [{ type: "text", text: "[From session ses_sender — respond normally here, do not reply back unless asked]" }],
        [{ type: "text", text: "hi" }],
      ])
    }),
  )
})
