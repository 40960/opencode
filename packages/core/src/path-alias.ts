export * as PathAlias from "./path-alias.js"

import { realpathSync } from "node:fs"
import path from "node:path"
import { FSUtil } from "@opencode/util/fs-util"
import { Global } from "@opencode/util/global"

export function expandHome(input: string) {
  if (input === "~") return Global.Path.home
  const homePrefix = process.platform === "win32" ? /^~[\\/]/ : /^~\//
  if (homePrefix.test(input)) return path.join(Global.Path.home, input.slice(2))
  return input
}

function splitAbsolute(value: string) {
  const root = path.parse(value).root
  return {
    root,
    parts: value
      .slice(root.length)
      .split(path.sep)
      .filter((part) => part.length > 0),
  }
}

/**
 * Resolves a path left to right, following symlinks at each existing prefix before applying
 * `..` to the real directory. A lexical `path.resolve` would collapse `link/..` before the
 * symlink is known and point at the wrong target.
 */
function walk(input: string, cwd: string) {
  const written = FSUtil.windowsPath(expandHome(input))
  const absolute = path.isAbsolute(written)
  const base = path.isAbsolute(cwd) ? cwd : path.resolve(cwd)
  const start = splitAbsolute(absolute ? written : base)
  let current = start.root
  const tail: string[] = []
  const advance = (parts: readonly string[]) => {
    for (const part of parts) {
      if (!part || part === ".") continue
      if (part === "..") {
        if (tail.length > 0) {
          tail.pop()
          continue
        }
        const parent = path.dirname(current)
        if (parent !== current) current = parent
        continue
      }
      if (tail.length > 0) {
        tail.push(part)
        continue
      }
      const next = path.join(current, part)
      try {
        current = FSUtil.windowsPath(realpathSync(next))
      } catch {
        tail.push(part)
      }
    }
  }
  advance(start.parts)
  if (!absolute) {
    advance(
      written
        .split(path.sep)
        .filter((part) => part.length > 0),
    )
  }
  return tail.length > 0 ? path.join(current, ...tail) : current
}

export function resolve(input: string, cwd = ".") {
  return walk(input, cwd)
}

export function normalize(input: string, cwd = ".") {
  return walk(input, cwd)
}

function comparable(value: string) {
  return process.platform === "win32" ? value.toLowerCase() : value
}

export function same(left: string, right: string, cwd = ".") {
  return comparable(normalize(left, cwd)) === comparable(normalize(right, cwd))
}

/** Raw and canonical spellings for a local absolute path resource; relative and environment-prefixed resources stay unchanged. */
export function variants(resource: string): readonly string[] {
  if (!path.isAbsolute(resource)) return [resource]
  const canonical = normalize(resource)
  if (comparable(canonical) === comparable(resource)) return [resource]
  return [resource, canonical]
}
