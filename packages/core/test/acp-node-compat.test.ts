import { describe, expect, test } from "bun:test"
import { mkdir, readdir, readFile, writeFile } from "node:fs/promises"
import path from "node:path"
import { pathToFileURL } from "node:url"
import { tmpdir } from "./fixture/tmpdir.js"

describe("ACP Node runtime compatibility", () => {
  test("ACP runtime modules do not call Bun-only globals", async () => {
    const dir = path.resolve(import.meta.dir, "../src/session/acp")
    const acpHolder = path.resolve(import.meta.dir, "../src/plugin/provider/antigravity")
    const targets = [
      ...(await readdir(dir)).filter((name) => name.endsWith(".ts")).map((name) => path.join(dir, name)),
      ...(await readdir(acpHolder)).filter((name) => name.endsWith(".ts")).map((name) => path.join(acpHolder, name)),
    ]
    const offenders = (
      await Promise.all(
        targets.map(async (file) => {
          const source = await readFile(file, "utf8")
          return /\bBun\./.test(source) ? path.basename(file) : undefined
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
      const pluginConfigDir = path.join(configDir, "plugins", "sample-plugin")
      await mkdir(pluginConfigDir, { recursive: true })
      await writeFile(
        path.join(configDir, "mcp_config.json"),
        JSON.stringify({
          mcpServers: {
            "opencode-deadbeef": { command: "node", args: ["stub.mjs"] },
            "native-stub": { command: "node", args: ["stub.mjs"] },
          },
        }),
      )
      await writeFile(
        path.join(pluginConfigDir, "mcp_config.json"),
        JSON.stringify({
          mcpServers: { "plugin-stub": { command: "node", args: ["stub.mjs"] } },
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
          `if (!names || names.size !== 3 || !names.has("opencode-deadbeef") || !names.has("native-stub") || !names.has("plugin-stub")) throw new Error("Unexpected names: " + JSON.stringify(names))`,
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

  test("managed Antigravity agent definition preparation runs under Node without a Bun global", async () => {
    const node = Bun.which("node")
    if (!node) throw new Error("Node executable is required to run ACP Node compatibility checks")
    const temp = await tmpdir()
    try {
      const outfile = path.join(temp.path, "managed-agent.mjs")
      const build = Bun.spawnSync([
        process.execPath,
        "build",
        path.resolve(import.meta.dir, "../src/plugin/provider/antigravity/managed-agent.ts"),
        "--target=node",
        "--format=esm",
        "--outfile",
        outfile,
      ])
      expect(build.exitCode).toBe(0)
      const profile = path.join(temp.path, "profile")
      const driver = path.join(temp.path, "managed-driver.mjs")
      await writeFile(
        driver,
        [
          `import { managedAgentSpec, prepareManagedAcpLaunch } from ${JSON.stringify(pathToFileURL(outfile).href)}`,
          `import { readFile } from "node:fs/promises"`,
          `import path from "node:path"`,
          `if (typeof Bun !== "undefined") throw new Error("Expected Node runtime without Bun global")`,
          `const spec = managedAgentSpec({ purpose: "text" })`,
          `if (!/^opencode-acp-[0-9a-f]{16}$/.test(spec.name) || spec.tools.length !== 0) throw new Error("Bad spec")`,
          `const prepared = await prepareManagedAcpLaunch({ command: ["agy", "acp"], env: { HOME: ${JSON.stringify(profile)}, USERPROFILE: ${JSON.stringify(profile)}, PATH: process.env.PATH }, options: { purpose: "text" } })`,
          `if (prepared.command.at(-2) !== "--agent" || prepared.command.at(-1) !== prepared.key) throw new Error("Bad command")`,
          `if (prepared.metadata.inheritMcp !== false || prepared.metadata.profileKind !== "account") throw new Error("Bad metadata")`,
          `const content = await readFile(path.join(${JSON.stringify(profile)}, ".gemini", "config", "agents", prepared.key, "agent.md"), "utf8")`,
          `if (!content.includes("mainAgent: true") || !content.includes("inheritMcp: false") || !content.includes("tools: []")) throw new Error("Bad agent.md")`,
          `console.log("NODE_MANAGED_AGENT_OK")`,
        ].join("\n"),
      )
      const run = Bun.spawnSync([node, driver], { stdout: "pipe", stderr: "pipe" })
      expect(run.stderr.toString()).toBe("")
      expect(run.exitCode).toBe(0)
      expect(run.stdout.toString()).toContain("NODE_MANAGED_AGENT_OK")
    } finally {
      await temp[Symbol.asyncDispose]()
    }
  })
})
