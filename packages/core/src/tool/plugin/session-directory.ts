export * as SessionDirectory from "./session-directory.js"

import { ToolFailure } from "@opencode/ai/effect"
import { AbsolutePath } from "@opencode/schema/schema"
import { FSUtil } from "@opencode/util/fs-util"
import { Effect } from "effect"
import path from "node:path"
import type { Environment } from "../../environment/index.js"
import type { FileAccess } from "../../file-access.js"

const MAX_LINKS = 40

const canonicalPath = (
  fs: FSUtil.Interface,
  input: string,
  links: number,
): Effect.Effect<AbsolutePath, ToolFailure> =>
  Effect.gen(function* () {
    if (links > MAX_LINKS)
      return yield* new ToolFailure({ message: `Unable to resolve directory ${input}: too many symbolic links.` })
    const absolute = path.resolve(input)
    const root = path.parse(absolute).root
    const segments = absolute.slice(root.length).split(path.sep).filter(Boolean)
    let current = root
    for (let index = 0; index < segments.length; index++) {
      const next = path.join(current, segments[index]!)
      const resolved = yield* fs.realPath(next).pipe(Effect.catch(() => Effect.undefined))
      if (resolved !== undefined) {
        current = resolved
        continue
      }
      const link = yield* fs.readLink(next).pipe(Effect.catch(() => Effect.undefined))
      if (link !== undefined) {
        const target = path.resolve(path.dirname(next), link)
        return yield* canonicalPath(fs, path.join(target, ...segments.slice(index + 1)), links + 1)
      }
      return AbsolutePath.make(path.join(current, ...segments.slice(index)))
    }
    return AbsolutePath.make(current)
  })

/** Resolves every symlink it can see without requiring the final destination to exist. */
export const canonical = (fs: FSUtil.Interface, input: AbsolutePath) => canonicalPath(fs, input, 0)

/** Resolves a session destination and authorizes leaving the project before any existence or type check. */
export const resolve = <E>(
  input: {
    readonly access: FileAccess.Interface
    readonly fs: FSUtil.Interface
    readonly base: AbsolutePath
    readonly requested: AbsolutePath
    readonly environmentID: Environment.ID
    readonly context: FileAccess.Invocation
    readonly worktrees: () => Effect.Effect<ReadonlyArray<{ readonly directory: AbsolutePath }>, E>
  },
) =>
  Effect.gen(function* () {
    const base = yield* canonical(input.fs, input.base)
    const directory = yield* canonical(input.fs, input.requested)
    const target = yield* input.access.resolve({
      path: directory,
      kind: "directory",
      base: { absolute: base, environment: { id: input.environmentID } },
    })
    if (target.externalDirectory) {
      const worktrees = yield* input.worktrees()
      const canonicalWorktrees = yield* Effect.forEach(worktrees, (worktree) =>
        canonical(input.fs, worktree.directory),
      )
      if (!canonicalWorktrees.some((worktree) => FSUtil.contains(worktree, directory)))
        yield* input.access.authorizeExternal([target], input.context)
    }
    return { directory, target }
  })
