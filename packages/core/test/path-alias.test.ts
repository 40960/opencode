import { describe, expect, test } from "bun:test"
import path from "node:path"
import { PathAlias } from "../src/path-alias.js"

describe("PathAlias path resolution", () => {
  test("expandHome keeps trailing dot-dot segments for the walker", () => {
    expect(PathAlias.expandHome("~", "/home/demo", path.posix)).toBe("/home/demo")
    expect(PathAlias.expandHome("~/allowed/link/../secret.txt", "/home/demo", path.posix)).toBe(
      "/home/demo/allowed/link/../secret.txt",
    )
    expect(PathAlias.expandHome("~\\allowed\\link\\..\\secret.txt", "C:\\Users\\demo", path.win32)).toBe(
      "C:\\Users\\demo\\allowed\\link\\..\\secret.txt",
    )
  })

  test("splitPath accepts Windows forward slashes for drive and UNC paths", () => {
    expect(PathAlias.splitPath("C:/allowed/link/../secret.txt", path.win32)).toEqual({
      root: "C:\\",
      parts: ["allowed", "link", "..", "secret.txt"],
    })
    expect(PathAlias.splitPath("//server/share/allowed/link/../secret.txt", path.win32)).toEqual({
      root: "\\\\server\\share\\",
      parts: ["allowed", "link", "..", "secret.txt"],
    })
  })

  test("walkPath resolves Windows symlinks before applying dot-dot on forward-slash paths", () => {
    const existing = new Set(["C:\\allowed", "C:\\secretdir", "C:\\secretdir\\sub", "C:\\secretdir\\secret.txt"])
    const links = new Map([["C:\\allowed\\link", "C:\\secretdir\\sub"]])
    const realpath = (value: string) => {
      const target = links.get(value) ?? (existing.has(value) ? value : undefined)
      if (!target) throw new Error(`ENOENT: ${value}`)
      return target
    }
    expect(
      PathAlias.walkPath("C:/allowed/link/../secret.txt", "C:/allowed", {
        rules: path.win32,
        home: "C:\\Users\\demo",
        realpath,
      }),
    ).toBe("C:\\secretdir\\secret.txt")
  })
})
