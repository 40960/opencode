export * as PathAlias from "./path-alias.js"

import { realpathSync } from "node:fs"
import path from "node:path"
import { FSUtil } from "@opencode/util/fs-util"
import { Global } from "@opencode/util/global"

export function expandHome(input: string, home = Global.Path.home, rules: path.PlatformPath = path) {
  if (input === "~") return home
  const homePrefix = rules.sep === "\\" ? /^~[\\/]/ : /^~\//
  if (!homePrefix.test(input)) return input
  // Keep the trailing segments verbatim. Joining them lexically here would collapse `link/..`
  // before the walker can resolve `link` as a symlink.
  return `${home.replace(/[\\/]+$/, "")}${rules.sep}${input.slice(2)}`
}

export function splitPath(value: string, rules: path.PlatformPath = path) {
  const normalized = rules.sep === "\\" ? value.replaceAll("/", "\\") : value
  const root = rules.parse(normalized).root
  return {
    root,
    parts: normalized
      .slice(root.length)
      .split(rules.sep)
      .filter((part) => part.length > 0),
  }
}

export interface WalkOptions {
  readonly rules?: path.PlatformPath
  readonly home?: string
  readonly realpath?: (value: string) => string
}

/**
 * Resolves a path left to right, following symlinks at each existing prefix before applying
 * `..` to the real directory. A lexical `path.resolve` would collapse `link/..` before the
 * symlink is known and point at the wrong target.
 */
export function walkPath(input: string, cwd = ".", options?: WalkOptions) {
  const rules = options?.rules ?? path
  const home = options?.home ?? Global.Path.home
  const platform = rules === path ? FSUtil.windowsPath : (value: string) => value
  const real = options?.realpath ?? ((value: string) => platform(realpathSync(value)))
  const written = platform(expandHome(input, home, rules))
  const absolute = rules.isAbsolute(written)
  const base = rules.isAbsolute(cwd) ? cwd : rules.resolve(cwd)
  const start = splitPath(absolute ? written : base, rules)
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
        const parent = rules.dirname(current)
        if (parent !== current) current = parent
        continue
      }
      if (tail.length > 0) {
        tail.push(part)
        continue
      }
      const next = rules.join(current, part)
      try {
        current = platform(real(next))
      } catch {
        tail.push(part)
      }
    }
  }
  advance(start.parts)
  if (!absolute) advance(splitPath(written, rules).parts)
  return tail.length > 0 ? rules.join(current, ...tail) : current
}

export function resolve(input: string, cwd = ".") {
  return walkPath(input, cwd)
}

export function normalize(input: string, cwd = ".") {
  return walkPath(input, cwd)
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
