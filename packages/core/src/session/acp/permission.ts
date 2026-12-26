export * as SessionAcpPermission from "./permission.js"

import type { ToolCallUpdate } from "@agentclientprotocol/sdk"
import { FSUtil } from "@opencode/util/fs-util"
import { Array, Effect, Option } from "effect"
import { statSync } from "node:fs"
import path from "node:path"
import { Agent } from "../../agent.js"
import { Environment } from "../../environment/index.js"
import { EnvironmentPath } from "../../environment/path.js"
import { FileAccess } from "../../file-access.js"
import { PathAlias } from "../../path-alias.js"
import { Permission } from "../../permission.js"
import { ShellPermissions } from "../../shell/permissions.js"
import { ShellSelect } from "../../shell/select.js"
import { AbsolutePath } from "../../schema.js"
import { Skill } from "../../skill.js"
import { fetchURL } from "../../tool/plugin/webfetch.js"
import { SessionStore } from "../store.js"
import type { ToolPermission } from "./tool.js"

function isRegularFile(file: string) {
  try {
    return statSync(file).isFile()
  } catch {
    return false
  }
}

/**
 * Evaluates ACP permission requests emitted by the agent using OpenCode's native permission policy
 * (rules, external-directory approvals, and saved "always" answers). Operations that the agent executes
 * without requesting client permission remain governed by the agent's own permission and sandbox settings.
 */
export const make = Effect.gen(function* () {
  const permission = yield* Permission.Service
  const access = yield* FileAccess.Service
  const environment = yield* Environment.Service
  const select = yield* ShellSelect.Service
  const agents = yield* Agent.Service
  const store = yield* SessionStore.Service
  const skills = yield* Effect.serviceOption(Skill.Service)

  /** Fails when OpenCode rejects the request. */
  return Effect.fn("SessionAcpPermission.authorize")(function* (
    request: ToolPermission,
    tool: ToolCallUpdate,
    backendID: string,
    context: FileAccess.Invocation,
    cwd: string,
  ) {
    // Bridge approvals require the active turn's bridge and must not reach this authorizer.
    if (request.action === "bridge") return false
    const metadata = { [backendID]: true, title: tool.title, input: tool.rawInput }
    const base = { absolute: AbsolutePath.make(cwd), environment }
    const assert = (input: Omit<Permission.AssertInput, "sessionID" | "agent" | "source">) =>
      permission.assert({ ...input, ...Permission.invocation(context) }, { notifyOnInterrupt: true })
    const resolveInput = (file: string) => {
      // Only valid rooted environment paths (local:/…, machine:/…, wrk_…:/…) are resolved by
      // FileAccess. A local colon-named path such as `a:link/../secret.txt` must go through
      // PathAlias so its symlink and `..` resolve before permission checks.
      if (EnvironmentPath.parse(file)) return file
      return PathAlias.normalize(file, cwd)
    }

    if (request.action === "webfetch") {
      const url = yield* Effect.try({ try: () => fetchURL(request.url).href, catch: (error) => error })
      // Respect rules written for either the submitted URL or the parsed request target.
      const written = request.url.trim().split("#")[0]
      yield* assert({
        action: "webfetch",
        resources: written === url ? [url] : [written, url],
        save: Permission.site(url),
        metadata: { ...metadata, url },
      })
      return true
    }

    if (request.action === "websearch") {
      yield* assert({
        action: "websearch",
        resources: [request.query],
        save: ["*"],
        metadata,
      })
      return true
    }

    if (request.action === "grep" || request.action === "glob") {
      const paths = request.paths.length > 0 ? request.paths : ["."]
      const targets = yield* Effect.forEach(paths, (file) =>
        access.resolve({ path: resolveInput(file), base, kind: request.action === "glob" ? "directory" : undefined }),
      )
      yield* access.authorizeExternal(targets, context, metadata, { notifyOnInterrupt: true })
      yield* assert({
        action: request.action,
        resources: [request.pattern],
        save: ["*"],
        metadata,
      })
      return true
    }

    if (request.action === "shell") {
      const target = yield* access.resolve({ path: request.cwd ?? ".", base, kind: "directory" })
      const requests = yield* ShellPermissions.requests(access, {
        command: request.command,
        program: yield* select.resolve({ priority: "compat" }),
        target,
        policy: Effect.gen(function* () {
          const session = yield* store.get(context.sessionID)
          const agent = yield* agents.resolve(context.agent)
          return Permission.Policy.fromRules(agent?.permissions ?? [], session?.permissions ?? [])
        }),
      })
      yield* Effect.forEach(
        requests,
        (item) => assert({ ...item, metadata: { ...("metadata" in item ? item.metadata : {}), ...metadata } }),
        {
          discard: true,
        },
      )
      return true
    }

    if (request.action === "read") {
      const skillService = Option.getOrUndefined(skills)
      const registered =
        environment.local && skillService
          ? (yield* skillService.list()).flatMap((skill) => {
              if (Skill.isUri(skill.path) || !path.isAbsolute(skill.path)) return []
              const definition = PathAlias.normalize(skill.path, cwd)
              if (!isRegularFile(definition)) return []
              const basename = path.basename(definition)
              const isManifest = basename === "SKILL.md"
              // Only concrete skill definition files are eligible. Per-skill SKILL.md folders allow
              // their supporting files; flat <id>.md definitions allow only that exact file.
              if (!isManifest && basename !== `${String(skill.id)}.md`) return []
              const directory = path.dirname(definition)
              return [{ skill, directory, exact: isManifest ? undefined : definition }]
            })
          : []
      const matchedSkills: Skill.Info[] = []
      const regularPaths: string[] = []
      for (const file of request.paths) {
        const target = PathAlias.normalize(file, cwd)
        const match = registered
          .filter((entry) =>
            entry.exact
              ? target === entry.exact
              : FSUtil.contains(entry.directory, target, environment.path),
          )
          .toSorted((left, right) => right.directory.length - left.directory.length)[0]
        if (!match) {
          regularPaths.push(file)
          continue
        }
        if (!matchedSkills.some((skill) => skill.id === match.skill.id)) matchedSkills.push(match.skill)
      }
      if (skillService) {
        for (const skill of matchedSkills) {
          yield* assert({
            action: "skill",
            ...(yield* skillService.approval(skill.id)),
            metadata: { ...metadata, skill: skill.id },
          })
        }
      }
      if (regularPaths.length > 0) {
        const targets = yield* Effect.forEach(regularPaths, (file) =>
          access.resolve({ path: resolveInput(file), base, kind: undefined }),
        )
        yield* access.authorizeExternal(targets, context, metadata, { notifyOnInterrupt: true })
        yield* assert({
          action: "read",
          resources: targets.map((target) => target.resource),
          save: Array.dedupe(targets.map(FileAccess.always)),
          metadata,
        })
      }
      return true
    }

    const targets = yield* Effect.forEach(request.paths, (file) =>
      access.resolve({ path: resolveInput(file), base, kind: request.action === "edit" ? "file" : undefined }),
    )
    yield* access.authorizeExternal(targets, context, metadata, { notifyOnInterrupt: true })
    yield* assert({
      action: request.action,
      resources: targets.map((target) => target.resource),
      save: Array.dedupe(targets.map(FileAccess.always)),
      metadata: request.action === "edit" && request.files.length ? { ...metadata, files: request.files } : metadata,
    })
    return true
  })
})
