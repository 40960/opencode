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

export function resolve(input: string, cwd = ".") {
  return path.resolve(cwd, FSUtil.windowsPath(expandHome(input)))
}

function realpathWithExistingAncestor(resolved: string) {
  const tail: string[] = []
  let current = resolved
  while (true) {
    try {
      const real = FSUtil.windowsPath(realpathSync(current))
      return tail.length > 0 ? path.join(real, ...tail.reverse()) : real
    } catch {
      const parent = path.dirname(current)
      if (parent === current) return resolved
      tail.push(path.basename(current))
      current = parent
    }
  }
}

export function normalize(input: string, cwd = ".") {
  return realpathWithExistingAncestor(resolve(input, cwd))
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
