import { $ } from "bun"
import { expect } from "bun:test"
import fs from "fs/promises"
import path from "path"
import { Database } from "@opencode/core/database/database"
import { Environment } from "@opencode/core/environment/index"
import { Location } from "@opencode/core/location"
import { Permission } from "@opencode/core/permission"
import { Plugin } from "@opencode/core/plugin"
import { PluginHooks } from "@opencode/core/plugin/hooks"
import { PluginHost } from "@opencode/core/plugin/host"
import { Project } from "@opencode/core/project"
import { ProjectTable } from "@opencode/core/project/sql"
import { Provider } from "@opencode/core/provider"
import { AbsolutePath } from "@opencode/core/schema"
import { Session } from "@opencode/core/session"
import { Tool } from "@opencode/core/tool"
import { OpenCodeTools } from "@opencode/core/tool/plugin/opencode"
import { WorktreeTable } from "@opencode/core/worktree/sql"
import { WorktreeStrategies } from "@opencode/core/worktree/strategies"
import { Workspace } from "@opencode/core/workspace"
import { Model } from "@opencode/schema/model"
import { Effect, Layer } from "effect"
import { initRepo } from "./fixture/git"
import { tmpdirScoped } from "./fixture/tmpdir"
import { testEffect } from "./lib/effect"
import { permissionLayer, policyPermissionLayer, type PolicyPermissionState } from "./lib/permission"
import { codeModeListings, executeTool, toolIdentity } from "./lib/tool"
import { makePluginTestLayer, PluginTestLayer } from "./plugin/fixture"

const it = testEffect(PluginTestLayer)

const alpha = { id: "test/alpha", name: "Alpha", released: 300, variants: ["fast"], cost: [], status: "beta" }
const beta = { id: "other/beta", name: "Beta", released: 200, variants: [], cost: [], status: "active" }
const gamma = { id: "other/gamma", name: "Gamma Flash", released: 100, variants: [], cost: [], status: "active" }
const gammaFree = { ...gamma, id: "other/gamma-free", name: "Gamma Flash Free" }
const gammaOld = {
  id: "other/gamma-old",
  name: "Gamma Flash Old",
  released: 50,
  variants: [],
  cost: [],
  status: "active",
}

it.effect("groups available models by provider with paging", () =>
  Effect.gen(function* () {
    const catalog = yield* Provider.Service
    const plugins = yield* Plugin.Service
    const sessions = yield* Session.Service
    const location = yield* Location.Service
    const pluginHost = yield* PluginHost.make(plugins, "test")
    yield* catalog.transform((editor) => {
      editor.update(Provider.ID.make("other"), (provider) => {
        provider.name = "Other Provider"
      })
      editor.models.update(Provider.ID.make("test"), Model.ID.make("alpha"), (model) => {
        model.name = "Alpha"
        model.time.released = 300
        model.variants = [{ id: Model.VariantID.make("fast") }]
        model.status = "beta"
      })
      editor.models.update(Provider.ID.make("other"), Model.ID.make("beta"), (model) => {
        model.name = "Beta"
        model.time.released = 200
      })
      editor.models.update(Provider.ID.make("other"), Model.ID.make("gamma"), (model) => {
        model.name = "Gamma Flash"
        model.time.released = 100
        model.family = Model.Family.make("gamma")
      })
      // Same family and release day as gamma, like a free and a paid offering of one model.
      editor.models.update(Provider.ID.make("other"), Model.ID.make("gamma-free"), (model) => {
        model.name = "Gamma Flash Free"
        model.time.released = 100
        model.family = Model.Family.make("gamma")
      })
      editor.models.update(Provider.ID.make("other"), Model.ID.make("gamma-old"), (model) => {
        model.name = "Gamma Flash Old"
        model.time.released = 50
        model.family = Model.Family.make("gamma")
      })
      editor.models.update(Provider.ID.make("other"), Model.ID.make("disabled"), (model) => {
        model.time.released = 400
        model.enabled = false
      })
    })
    yield* OpenCodeTools.Plugin.effect(pluginHost)
    // The caller runs on `test`, which sorts first despite `other` coming earlier alphabetically.
    const session = yield* sessions.create({
      location: Location.Ref.make({ directory: location.directory }),
      model: Model.Ref.make({ providerID: Provider.ID.make("test"), id: Model.ID.make("alpha") }),
    })
    const registry = yield* Tool.Service
    const run = (input: Record<string, unknown>) =>
      executeTool(registry, {
        sessionID: session.id,
        ...toolIdentity,
        call: {
          type: "tool-call",
          id: `call-${JSON.stringify(input)}`,
          name: "execute",
          input: { code: `return await tools.opencode.models(${JSON.stringify(input)})` },
        },
      }).pipe(Effect.map((result) => JSON.parse(result.content?.[0]?.type === "text" ? result.content[0].text : "")))

    // Grouped by provider, newest first within each, disabled models excluded.
    expect(yield* run({})).toEqual({
      providers: [
        { id: "test", name: "test", models: [alpha] },
        { id: "other", name: "Other Provider", models: [beta, gamma, gammaFree] },
      ],
      total: 4,
      next: null,
    })

    // Paging slices the ordered list, so a page can end inside a provider group.
    expect(yield* run({ limit: 2 })).toEqual({
      providers: [
        { id: "test", name: "test", models: [alpha] },
        { id: "other", name: "Other Provider", models: [beta] },
      ],
      total: 4,
      next: 2,
    })
    expect(yield* run({ limit: 2, offset: 2 })).toEqual({
      providers: [{ id: "other", name: "Other Provider", models: [gamma, gammaFree] }],
      total: 4,
      next: null,
    })

    expect(yield* run({ provider: "other provider" })).toMatchObject({ total: 3, providers: [{ id: "other" }] })
    expect(yield* run({ provider: "test" })).toEqual({
      providers: [{ id: "test", name: "test", models: [alpha] }],
      total: 1,
      next: null,
    })

    // Every word of the query must appear somewhere in the reference or display name, ignoring case.
    expect(yield* run({ query: "GAMMA" })).toEqual({
      providers: [{ id: "other", name: "Other Provider", models: [gamma, gammaFree, gammaOld] }],
      total: 3,
      next: null,
    })
    expect(yield* run({ query: "test/" })).toMatchObject({ total: 1, providers: [{ id: "test" }] })
    expect(yield* run({ query: "other flash" })).toMatchObject({
      total: 3,
      providers: [{ models: [gamma, gammaFree, gammaOld] }],
    })
    expect(yield* run({ query: "gamma beta" })).toEqual({ providers: [], total: 0, next: null })

    // Browsing hides older versions of a family unless `all` is set; same-day siblings stay. Searches list every match.
    expect(yield* run({ all: true })).toMatchObject({
      total: 5,
      providers: [{ id: "test" }, { id: "other", models: [beta, gamma, gammaFree, gammaOld] }],
    })
    expect(yield* run({ query: "old" })).toMatchObject({ total: 1, providers: [{ models: [gammaOld] }] })
    expect(yield* run({ provider: "other", query: "alpha" })).toEqual({ providers: [], total: 0, next: null })
  }),
)

const approvals = {
  assertions: [] as Permission.AssertInput[],
  rejectEdit: false,
  denyAction: undefined as string | undefined,
  askAction: undefined as string | undefined,
}
const moveApprovals = { assertions: [] as Permission.AssertInput[], deny: undefined as string | undefined }
const moveIt = testEffect(
  makePluginTestLayer(
    permissionLayer({
      assert: (input) =>
        Effect.sync(() => void moveApprovals.assertions.push(input)).pipe(
          Effect.andThen(
            moveApprovals.deny === input.action
              ? Effect.fail(
                  new Permission.BlockedError({ rules: [], permission: input.action, resources: input.resources }),
                )
              : Effect.void,
          ),
        ),
    }),
  ),
)
const moveLive = process.platform === "win32" ? moveIt.live.skip : moveIt.live
const moveAliasState: PolicyPermissionState = { rules: [], assertions: [] }
const moveAliasIt = testEffect(makePluginTestLayer(policyPermissionLayer(moveAliasState)))
const moveAliasLive = process.platform === "win32" ? moveAliasIt.live.skip : moveAliasIt.live
const seedMoveProject = Effect.gen(function* () {
  const location = yield* Location.Service
  const db = (yield* Database.Service).db
  yield* db
    .insert(ProjectTable)
    .values({
      id: location.project.id,
      worktree: location.directory,
      sandboxes: [],
      time_created: 1,
      time_updated: 1,
    })
    .onConflictDoUpdate({ target: ProjectTable.id, set: { worktree: location.directory } })
    .run()
    .pipe(Effect.orDie)
})

const worktreeIt = testEffect(
  makePluginTestLayer(
    permissionLayer({
      assert: (input) =>
        Effect.gen(function* () {
          approvals.assertions.push(input)
          if (approvals.denyAction === input.action)
            return yield* new Permission.BlockedError({
              rules: [],
              permission: input.action,
              resources: input.resources,
            })
          if (approvals.askAction === input.action)
            return yield* new Permission.BlockedError({
              rules: [],
              permission: input.action,
              resources: input.resources,
              reason: `Permission requires approval: ${input.action}`,
            })
          if (approvals.rejectEdit && input.action === "edit")
            return yield* new Permission.CorrectedError({ feedback: "Keep this worktree" })
        }),
    }),
  ),
)

worktreeIt.live("creates, lists, and removes worktrees for the plugin's project", () =>
  Effect.gen(function* () {
    const plugins = yield* Plugin.Service
    const sessions = yield* Session.Service
    const location = yield* Location.Service
    const strategies = yield* WorktreeStrategies.Service
    const database = yield* Database.Service
    const parent = yield* tmpdirScoped()
    yield* Effect.promise(() => initRepo(location.directory))
    yield* database.db
      .insert(ProjectTable)
      .values({
        id: location.project.id,
        worktree: location.directory,
        sandboxes: [],
        time_created: 1,
        time_updated: 1,
      })
      .onConflictDoUpdate({ target: ProjectTable.id, set: { worktree: location.directory } })
      .run()
      .pipe(Effect.orDie)
    yield* database.db
      .insert(WorktreeTable)
      .values({ project_id: location.project.id, directory: location.directory })
      .onConflictDoNothing()
      .run()
      .pipe(Effect.orDie)
    yield* strategies.transform((editor) => editor.configure({ directory: AbsolutePath.make(parent.path) }))
    yield* OpenCodeTools.Plugin.effect(yield* PluginHost.make(plugins, "test"))
    const session = yield* sessions.create({ location: Location.Ref.make({ directory: location.directory }) })
    const registry = yield* Tool.Service
    const program = (code: string) =>
      executeTool(registry, {
        sessionID: session.id,
        ...toolIdentity,
        call: { type: "tool-call", id: `call-${code}`, name: "execute", input: { code } },
      })
    const call = (name: string, input: Record<string, unknown>) =>
      program(`return await tools.opencode.${name}(${JSON.stringify(input)})`)
    const run = (name: string, input: Record<string, unknown>) =>
      call(name, input).pipe(
        Effect.map((result) => JSON.parse(result.content?.[0]?.type === "text" ? result.content[0].text : "")),
      )
    const directory = path.join(parent.path, "task")

    expect(yield* run("worktree_create", { name: " task " })).toEqual({ directory })
    expect(yield* Effect.promise(() => fs.stat(directory).then((stat) => stat.isDirectory()))).toBe(true)
    expect((yield* run("worktree_list", {})).worktrees).toContainEqual({ directory, strategy: "git" })
    expect(
      approvals.assertions.some(
        (item) => item.action === "opencode_worktree_list" && item.resources[0] === "*" && item.save?.[0] === "*",
      ),
    ).toBe(true)

    // The project checkout is not a removable worktree.
    expect(yield* call("worktree_remove", { directory: location.directory })).toMatchObject({
      content: [
        {
          type: "text",
          text: `Error: Unable to remove ${location.directory}: it is not a worktree of this project. Use worktree_list to see the project's worktrees.\n    at <program>:1:14`,
        },
      ],
      metadata: { error: true },
    })
    expect(yield* Effect.promise(() => fs.stat(location.directory).then((stat) => stat.isDirectory()))).toBe(true)

    // A dirty worktree is kept, and the failure leaves the choice to force removal to the model.
    yield* Effect.promise(() => fs.writeFile(path.join(directory, "draft.txt"), "draft"))
    expect(yield* call("worktree_remove", { directory })).toMatchObject({
      content: [
        {
          type: "text",
          text: `Error: Unable to remove worktree ${directory}: it has modified or untracked files.\n    at <program>:1:14`,
        },
      ],
    })
    expect(yield* Effect.promise(() => Bun.file(path.join(directory, "draft.txt")).exists())).toBe(true)
    yield* Effect.promise(() => fs.rm(path.join(directory, "draft.txt")))

    // Removal requires the same approval as editing files in the worktree. Rejection feedback reaches the
    // program and the execute result, as it would reach the model from a direct call.
    approvals.assertions.length = 0
    approvals.rejectEdit = true
    expect(yield* call("worktree_remove", { directory })).toMatchObject({
      content: [{ type: "text", text: "Error: Keep this worktree\n    at <program>:1:14" }],
      metadata: { error: true },
    })
    expect(
      yield* program(
        `try { await tools.opencode.worktree_remove(${JSON.stringify({ directory })}) } catch (error) { return error.message }`,
      ),
    ).toMatchObject({ content: [{ type: "text", text: "Keep this worktree" }] })
    expect(yield* Effect.promise(() => Bun.file(path.join(directory, ".git")).exists())).toBe(true)
    approvals.rejectEdit = false

    // Relative paths resolve from the session's directory for both approval and removal.
    expect(yield* run("worktree_remove", { directory: path.relative(location.directory, directory) })).toEqual({
      directory,
      removed: true,
    })
    expect(yield* Effect.promise(() => Bun.file(path.join(directory, ".git")).exists())).toBe(false)
    // Permission resources always use forward slashes, including on Windows.
    const resource = directory.replaceAll("\\", "/")
    expect(approvals.assertions.filter((item) => item.action === "edit")).toMatchObject([
      { action: "edit", resources: [resource], save: ["*"], sessionID: session.id },
      { action: "edit", resources: [resource], save: ["*"], sessionID: session.id },
      { action: "edit", resources: [resource], save: ["*"], sessionID: session.id },
    ])
    expect((yield* run("worktree_list", {})).worktrees).not.toContainEqual({ directory, strategy: "git" })

    // External git worktree changes are reconciled on list in both directions.
    const external = path.join(parent.path, "external")
    yield* Effect.promise(() => $`git worktree add --detach ${external} HEAD`.cwd(location.directory).quiet())
    expect((yield* run("worktree_list", {})).worktrees).toContainEqual({ directory: external, strategy: "git" })
    yield* Effect.promise(() => $`git worktree remove ${external}`.cwd(location.directory).quiet())
    yield* Effect.promise(() => $`git worktree prune`.cwd(location.directory).quiet())
    expect((yield* run("worktree_list", {})).worktrees).toEqual([{ directory: location.directory }])
  }),
)

worktreeIt.effect("checks opencode_worktree_list permission before listing", () =>
  Effect.gen(function* () {
    const plugins = yield* Plugin.Service
    const sessions = yield* Session.Service
    const location = yield* Location.Service
    yield* OpenCodeTools.Plugin.effect(yield* PluginHost.make(plugins, "test"))
    const session = yield* sessions.create({ location: Location.Ref.make({ directory: location.directory }) })
    const registry = yield* Tool.Service
    const list = () =>
      executeTool(registry, {
        sessionID: session.id,
        ...toolIdentity,
        call: {
          type: "tool-call",
          id: "call-worktree-list-permission",
          name: "execute",
          input: { code: "return await tools.opencode.worktree_list({})" },
        },
      })
    approvals.assertions.length = 0
    approvals.askAction = "opencode_worktree_list"
    const asked = yield* list()
    expect(asked.metadata?.error).toBe(true)
    expect(asked.content?.[0]).toMatchObject({
      type: "text",
      text: expect.stringContaining("Permission requires approval: opencode_worktree_list"),
    })

    approvals.askAction = undefined
    approvals.denyAction = "opencode_worktree_list"
    const denied = yield* list()
    expect(denied.metadata?.error).toBe(true)
    expect(denied.content?.[0]).toMatchObject({
      type: "text",
      text: expect.stringContaining("Permission denied: opencode_worktree_list"),
    })
    approvals.denyAction = undefined
    expect(approvals.assertions.map((item) => item.action)).toEqual([
      "opencode_worktree_list",
      "opencode_worktree_list",
    ])
    expect(approvals.assertions[0]).toMatchObject({ resources: ["*"], save: ["*"], sessionID: session.id })
  }),
)

it.effect("adapts the worktree session_move hint to execute, direct tools, or neither", () =>
  Effect.gen(function* () {
    const plugins = yield* Plugin.Service
    const hooks = yield* PluginHooks.Service
    const sessions = yield* Session.Service
    const location = yield* Location.Service
    yield* OpenCodeTools.Plugin.effect(yield* PluginHost.make(plugins, "test"))
    const model = Model.Ref.make({ providerID: Provider.ID.make("test"), id: Model.ID.make("alpha") })
    const trigger = (
      tools: Record<string, { description: string; input: Record<string, never> }>,
      sessionID = Session.ID.make("ses_opencode_hint"),
    ) =>
      hooks
        .trigger("session", "context", {
          sessionID,
          agent: toolIdentity.agent,
          model,
          system: [],
          messages: [],
          tools,
          options: {},
        })
        .pipe(Effect.map((event) => event.system.map((part) => part.text)))

    expect(yield* trigger({ execute: { description: "execute", input: {} } })).toEqual([
      "When you create a worktree outside the current working directory and intend to use it as your primary working directory, consider using `execute` to call `tools.opencode.session.move` and make the worktree the session's working directory.",
    ])
    expect(yield* trigger({ opencode_session_move: { description: "move", input: {} } })).toEqual([
      "When you create a worktree outside the current working directory and intend to use it as your primary working directory, consider calling `opencode_session_move` to make the worktree the session's working directory.",
    ])
    expect(yield* trigger({ read: { description: "read", input: {} } })).toEqual([])

    const denied = yield* sessions.create({
      location: Location.Ref.make({ directory: location.directory }),
      permissions: [{ action: "opencode_session_move", resource: "*", effect: "deny" }],
    })
    expect(yield* trigger({ execute: { description: "execute", input: {} } }, denied.id)).toEqual([])
    expect(yield* trigger({ opencode_session_move: { description: "move", input: {} } }, denied.id)).toEqual([])
  }),
)

const confinedID = Workspace.ID.make("wrk_opencode_tools")
const confinedDirectory = AbsolutePath.make("/workspace")
const confined = testEffect(
  makePluginTestLayer(undefined, undefined, [
    Location.node.replace(
      Layer.succeed(
        Location.Service,
        Location.Service.of({
          directory: confinedDirectory,
          workspaceID: confinedID,
          project: {
            id: Project.ID.global,
            directory: confinedDirectory,
            canonical: confinedDirectory,
          },
        }),
      ),
    ),
    Environment.node.replace(
      Layer.succeed(Environment.Service, Environment.workspace(confinedID, Environment.makeMemoryDriver())),
    ),
  ]),
)

confined.effect("withholds session moves and worktrees from a confined workspace environment", () =>
  Effect.gen(function* () {
    const plugins = yield* Plugin.Service
    const hooks = yield* PluginHooks.Service
    const model = Model.Ref.make({ providerID: Provider.ID.make("test"), id: Model.ID.make("alpha") })
    yield* OpenCodeTools.Plugin.effect(yield* PluginHost.make(plugins, "test"))

    const snapshot = yield* (yield* Tool.Service).snapshot()
    const paths = snapshot.codeModeCatalog ? codeModeListings(snapshot.codeModeCatalog).map((entry) => entry.path) : []
    expect(paths).toContain("opencode.session.rename")
    expect(paths).toContain("opencode.models")
    expect(paths).not.toContain("opencode.session.move")
    expect(paths).not.toContain("opencode.worktree_create")
    expect(paths).not.toContain("opencode.worktree_list")
    expect(paths).not.toContain("opencode.worktree_remove")

    // The worktree hint names tools this environment does not register.
    const event = yield* hooks.trigger("session", "context", {
      sessionID: Session.ID.make("ses_opencode_confined"),
      agent: toolIdentity.agent,
      model,
      system: [],
      messages: [],
      tools: { execute: { description: "execute", input: {} } },
      options: {},
    })
    expect(event.system).toEqual([])
  }),
)

moveLive("requires external_directory approval for a session move through a symlink escaping the project", () =>
  Effect.gen(function* () {
    const plugins = yield* Plugin.Service
    const sessions = yield* Session.Service
    const location = yield* Location.Service
    yield* OpenCodeTools.Plugin.effect(yield* PluginHost.make(plugins, "test"))
    yield* seedMoveProject
    const outside = (yield* tmpdirScoped()).path
    const outsideReal = yield* Effect.promise(() => fs.realpath(outside))
    yield* Effect.promise(() => fs.mkdir(path.join(outside, "existing"), { recursive: true }))
    yield* Effect.promise(() => fs.symlink(path.join(outside, "existing"), path.join(location.directory, "escape")))
    yield* Effect.promise(() =>
      fs.symlink(path.join(outside, "missing"), path.join(location.directory, "escape-missing")),
    )
    const session = yield* sessions.create({ location: Location.Ref.make({ directory: location.directory }) })
    const registry = yield* Tool.Service
    const move = (directory: string) =>
      executeTool(registry, {
        sessionID: session.id,
        ...toolIdentity,
        call: {
          type: "tool-call",
          id: `call-move-${directory}`,
          name: "execute",
          input: { code: `return await tools.opencode.session.move({ directory: ${JSON.stringify(directory)} })` },
        },
      })
    moveApprovals.assertions.length = 0
    moveApprovals.deny = "external_directory"
    const existing = yield* move("escape")
    expect(existing.content?.[0]).toMatchObject({ type: "text", text: expect.stringContaining("Permission denied: external_directory") })
    const external = moveApprovals.assertions.filter((input) => input.action === "external_directory")
    expect(external).toHaveLength(1)
    expect(external[0]!.resources.some((resource) => resource.startsWith(outsideReal))).toBe(true)
    expect((yield* sessions.get(session.id)).location.directory).toBe(location.directory)

    moveApprovals.assertions.length = 0
    const missing = yield* move("escape-missing")
    expect(missing.content?.[0]).toMatchObject({ type: "text", text: expect.stringContaining("Permission denied: external_directory") })
    expect(missing.content?.[0]).not.toMatchObject({ text: expect.stringContaining("does not exist") })
    expect(moveApprovals.assertions.some((input) => input.action === "external_directory")).toBe(true)
    expect((yield* sessions.get(session.id)).location.directory).toBe(location.directory)

    // A symlink inside a project worktree that escapes the worktree also needs external_directory approval.
    const worktree = path.join(outside, "worktree")
    yield* Effect.promise(() => fs.mkdir(worktree, { recursive: true }))
    yield* Effect.promise(() => fs.symlink(path.join(outside, "existing"), path.join(worktree, "link")))
    const db = (yield* Database.Service).db
    yield* db
      .insert(WorktreeTable)
      .values({ project_id: location.project.id, directory: AbsolutePath.make(worktree) })
      .onConflictDoNothing()
      .run()
      .pipe(Effect.orDie)
    moveApprovals.assertions.length = 0
    const escapedWorktree = yield* move(path.join(worktree, "link"))
    expect(escapedWorktree.content?.[0]).toMatchObject({
      type: "text",
      text: expect.stringContaining("Permission denied: external_directory"),
    })
    expect(moveApprovals.assertions.filter((input) => input.action === "external_directory")).toHaveLength(1)
    expect((yield* sessions.get(session.id)).location.directory).toBe(location.directory)
    moveApprovals.deny = undefined
  }),
)

moveLive("does not ask external_directory for a session move through a project-internal symlink", () =>
  Effect.gen(function* () {
    const plugins = yield* Plugin.Service
    const sessions = yield* Session.Service
    const location = yield* Location.Service
    yield* seedMoveProject
    yield* OpenCodeTools.Plugin.effect(yield* PluginHost.make(plugins, "test"))
    const target = path.join(location.directory, "real-target")
    yield* Effect.promise(() => fs.mkdir(target, { recursive: true }))
    yield* Effect.promise(() => fs.symlink(target, path.join(location.directory, "inside-link")))
    const realTarget = yield* Effect.promise(() => fs.realpath(target))
    const session = yield* sessions.create({ location: Location.Ref.make({ directory: location.directory }) })
    const registry = yield* Tool.Service
    moveApprovals.assertions.length = 0
    moveApprovals.deny = undefined
    const result = yield* executeTool(registry, {
      sessionID: session.id,
      ...toolIdentity,
      call: {
        type: "tool-call",
        id: "call-move-inside-link",
        name: "execute",
        input: { code: 'return await tools.opencode.session.move({ directory: "inside-link" })' },
      },
    })
    expect(result.metadata?.error).not.toBe(true)
    expect(moveApprovals.assertions.some((input) => input.action === "external_directory")).toBe(false)
    expect(moveApprovals.assertions.some((input) => input.action === "opencode_session_move")).toBe(true)
    expect((yield* sessions.get(session.id)).location.directory).toBe(AbsolutePath.make(realTarget))
  }),
)

moveAliasLive("matches external_directory and session move rules written against a symlink alias", () =>
  Effect.gen(function* () {
    const plugins = yield* Plugin.Service
    const sessions = yield* Session.Service
    const location = yield* Location.Service
    yield* seedMoveProject
    yield* OpenCodeTools.Plugin.effect(yield* PluginHost.make(plugins, "test"))
    const outside = (yield* tmpdirScoped()).path
    const real = path.join(outside, "private-tmp")
    const alias = path.join(outside, "tmp")
    const child = path.join(real, "child")
    yield* Effect.promise(() => fs.mkdir(child, { recursive: true }))
    yield* Effect.promise(() => fs.symlink(real, alias))
    const realChild = yield* Effect.promise(() => fs.realpath(child))
    const aliasChild = path.join(alias, "child")
    const session = yield* sessions.create({ location: Location.Ref.make({ directory: location.directory }) })
    const registry = yield* Tool.Service
    const move = (directory: string) =>
      executeTool(registry, {
        sessionID: session.id,
        ...toolIdentity,
        call: {
          type: "tool-call",
          id: `call-move-alias-${directory}`,
          name: "execute",
          input: { code: `return await tools.opencode.session.move({ directory: ${JSON.stringify(directory)} })` },
        },
      })

    moveAliasState.rules = [
      { action: "external_directory", resource: `${alias}/*`, effect: "deny" },
      { action: "opencode_session_move", resource: "*", effect: "allow" },
    ]
    moveAliasState.assertions.length = 0
    const deniedExternal = yield* move(aliasChild)
    expect(deniedExternal.content?.[0]).toMatchObject({
      type: "text",
      text: expect.stringContaining("Permission denied: external_directory"),
    })
    expect((yield* sessions.get(session.id)).location.directory).toBe(location.directory)

    moveAliasState.rules = [
      { action: "external_directory", resource: `${alias}/*`, effect: "allow" },
      { action: "opencode_session_move", resource: `${alias}/*`, effect: "deny" },
    ]
    const deniedMove = yield* move(aliasChild)
    expect(deniedMove.content?.[0]).toMatchObject({
      type: "text",
      text: expect.stringContaining("Permission denied: opencode_session_move"),
    })
    expect((yield* sessions.get(session.id)).location.directory).toBe(location.directory)

    moveAliasState.rules = [
      { action: "external_directory", resource: `${alias}/*`, effect: "allow" },
      { action: "opencode_session_move", resource: `${alias}/*`, effect: "allow" },
    ]
    moveAliasState.assertions.length = 0
    const moved = yield* move(aliasChild)
    expect(moved.metadata?.error).not.toBe(true)
    expect((yield* sessions.get(session.id)).location.directory).toBe(AbsolutePath.make(realChild))
    const external = moveAliasState.assertions.find(({ input }) => input.action === "external_directory")
    expect(external?.input.resources).toEqual([`${realChild}/*`])
    expect(external?.options?.aliases?.[`${realChild}/*`]).toEqual([`${aliasChild}/*`])
    const moveAssertion = moveAliasState.assertions.find(({ input }) => input.action === "opencode_session_move")
    expect(moveAssertion?.options?.aliases?.[realChild]).toEqual([aliasChild])
  }),
)

moveAliasLive("does not let an in-project symlink escape borrow a project rule for session move", () =>
  Effect.gen(function* () {
    const plugins = yield* Plugin.Service
    const sessions = yield* Session.Service
    const location = yield* Location.Service
    yield* seedMoveProject
    yield* OpenCodeTools.Plugin.effect(yield* PluginHost.make(plugins, "test"))
    const outside = (yield* tmpdirScoped()).path
    const existing = path.join(outside, "existing")
    yield* Effect.promise(() => fs.mkdir(existing, { recursive: true }))
    const outsideReal = yield* Effect.promise(() => fs.realpath(existing))
    yield* Effect.promise(() => fs.symlink(existing, path.join(location.directory, "escape-rule")))
    const session = yield* sessions.create({ location: Location.Ref.make({ directory: location.directory }) })
    const registry = yield* Tool.Service
    moveAliasState.rules = [
      { action: "external_directory", resource: `${location.directory}/*`, effect: "allow" },
      { action: "opencode_session_move", resource: "*", effect: "allow" },
    ]
    moveAliasState.assertions.length = 0
    const result = yield* executeTool(registry, {
      sessionID: session.id,
      ...toolIdentity,
      call: {
        type: "tool-call",
        id: "call-move-escaping-rule",
        name: "execute",
        input: { code: 'return await tools.opencode.session.move({ directory: "escape-rule" })' },
      },
    })
    expect(result.content?.[0]).toMatchObject({
      type: "text",
      text: expect.stringContaining("Permission requires approval: external_directory"),
    })
    expect((yield* sessions.get(session.id)).location.directory).toBe(location.directory)
    const external = moveAliasState.assertions.find(({ input }) => input.action === "external_directory")
    expect(external?.input.resources).toEqual([`${outsideReal}/*`])
    expect(external?.options?.aliases?.[`${outsideReal}/*`]).toBeUndefined()
  }),
)

it.effect("refuses to move a session that belongs to a workspace environment", () =>
  Effect.gen(function* () {
    const plugins = yield* Plugin.Service
    const sessions = yield* Session.Service
    const location = yield* Location.Service
    yield* OpenCodeTools.Plugin.effect(yield* PluginHost.make(plugins, "test"))
    const caller = yield* sessions.create({ location: Location.Ref.make({ directory: location.directory }) })
    const sandboxed = yield* sessions.create({
      location: Location.Ref.make({ directory: confinedDirectory, workspaceID: confinedID }),
    })
    const registry = yield* Tool.Service

    // A local caller may still name a workspace session, and moving it would strip its confinement.
    expect(
      yield* executeTool(registry, {
        sessionID: caller.id,
        ...toolIdentity,
        call: {
          type: "tool-call",
          id: "call-move-workspace-session",
          name: "execute",
          input: {
            code: `return await tools.opencode.session.move({ sessionID: ${JSON.stringify(sandboxed.id)}, directory: ${JSON.stringify(location.directory)} })`,
          },
        },
      }),
    ).toMatchObject({
      content: [
        {
          type: "text",
          text: `Error: Unable to move session ${sandboxed.id}: a session in a workspace environment cannot change directories.\n    at <program>:1:14`,
        },
      ],
      metadata: { error: true },
    })
    expect((yield* sessions.get(sandboxed.id)).location.workspaceID).toBe(confinedID)
  }),
)
