import { describe, expect, test } from "bun:test"
import { mkdir, readdir, readFile, writeFile } from "node:fs/promises"
import path from "node:path"
import { pathToFileURL } from "node:url"
import { tmpdir } from "./fixture/tmpdir.js"

describe("ACP Node runtime compatibility", () => {
  test("ACP runtime modules do not call Bun-only globals", async () => {
    const dir = path.resolve(import.meta.dir, "../src/session/acp")
    const files = (await readdir(dir)).filter((name) => name.endsWith(".ts"))
    const offenders = (
      await Promise.all(
        files.map(async (name) => {
          const source = await readFile(path.join(dir, name), "utf8")
          return /\bBun\./.test(source) ? name : undefined
        }),
      )
    ).filter((name): name is string => name !== undefined)
    expect(offenders).toEqual([])
  })

  test("workspace MCP name discovery runs under Node without a Bun global", async () => {
    const node = Bun.which("node")
    if (!node) throw new Error("Node executable is required to run ACP Node compatibility checks")
    const temp = await tmpdir()
    try {
      const project = path.join(temp.path, "project")
      const configDir = path.join(project, ".agents")
      await mkdir(configDir, { recursive: true })
      await writeFile(
        path.join(configDir, "mcp_config.json"),
        JSON.stringify({
          mcpServers: {
            "opencode-deadbeef": { command: "node", args: ["stub.mjs"] },
            "native-stub": { command: "node", args: ["stub.mjs"] },
          },
        }),
      )
      const outfile = path.join(temp.path, "workspace-mcp.mjs")
      const build = Bun.spawnSync([
        process.execPath,
        "build",
        path.resolve(import.meta.dir, "../src/session/acp/workspace-mcp.ts"),
        "--target=node",
        "--format=esm",
        "--outfile",
        outfile,
      ])
      expect(build.exitCode).toBe(0)
      const driver = path.join(temp.path, "driver.mjs")
      await writeFile(
        driver,
        [
          `import { workspaceMcpServerNames } from ${JSON.stringify(pathToFileURL(outfile).href)}`,
          `if (typeof Bun !== "undefined") throw new Error("Expected Node runtime without Bun global")`,
          `const names = await workspaceMcpServerNames(${JSON.stringify(project)})`,
          `const missing = await workspaceMcpServerNames(${JSON.stringify(path.join(temp.path, "missing"))})`,
          `if (missing !== undefined) throw new Error("Expected undefined for missing workspace config")`,
          `if (!names || names.size !== 2 || !names.has("opencode-deadbeef") || !names.has("native-stub")) throw new Error("Unexpected names: " + JSON.stringify(names))`,
          `console.log("NODE_WS_MCP_OK")`,
        ].join("\n"),
      )
      const run = Bun.spawnSync([node, driver], { stdout: "pipe", stderr: "pipe" })
      expect(run.stderr.toString()).toBe("")
      expect(run.exitCode).toBe(0)
      expect(run.stdout.toString()).toContain("NODE_WS_MCP_OK")
    } finally {
      await temp[Symbol.asyncDispose]()
    }
  })
})
