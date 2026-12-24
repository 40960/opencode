import { describe, expect, test } from "bun:test"
import { chmod, readdir, readFile, writeFile } from "node:fs/promises"
import path from "node:path"
import { PermissionPolicy } from "../src/permission/policy.js"
import { connectAntigravity } from "../src/plugin/provider/antigravity/connection.js"
import {
  ANTIGRAVITY_NATIVE_TOOLS,
  managedAgentSpec,
  prepareManagedAcpLaunch,
} from "../src/plugin/provider/antigravity/managed-agent.js"
import { tmpdir } from "./fixture/tmpdir.js"

const denyAllAllow = (...actions: string[]) =>
  PermissionPolicy.fromRules([
    { action: "*", resource: "*", effect: "deny" },
    ...actions.map((action) => ({ action, resource: "*", effect: "allow" as const })),
  ])

describe("Antigravity managed ACP agent", () => {
  test("trims native tools from bridge availability and permission policy while excluding ask_question and swarm", () => {
    const build = managedAgentSpec({
      toolPolicy: PermissionPolicy.fromRules([]),
      bridgeActive: true,
      bridgeTools: new Set(["shell", "subagent", "skill"]),
    })
    expect(build.name).toMatch(/^opencode-acp-[0-9a-f]{16}$/)
    expect(build.tools).toContain("read_file")
    expect(build.tools).toContain("edit_file")
    expect(build.tools).toContain("write_file")
    expect(build.tools).toContain("manage_task")
    expect(build.tools).toContain("search_web")
    expect(build.tools).not.toContain("run_command")
    expect(build.tools).not.toContain("invoke_subagent")
    expect(build.tools).not.toContain("define_subagent")
    expect(build.tools).not.toContain("manage_subagents")
    expect(build.tools).not.toContain("ask_question")
    expect(build.tools).not.toContain("swarm")
    expect(build.content).toContain("mainAgent: true")
    expect(build.content).toContain("inheritMcp: false")
    expect(build.content).not.toContain("ask_question")
    expect(build.content).not.toContain("swarm")

    const explore = managedAgentSpec({
      toolPolicy: denyAllAllow("read", "shell", "webfetch", "websearch"),
      bridgeActive: true,
      bridgeTools: new Set(["shell", "read", "webfetch", "websearch"]),
    })
    expect(explore.tools).toEqual(["read_file", "search_web"])
    expect(explore.content).not.toContain("edit_file")
    expect(explore.content).not.toContain("write_file")
    expect(explore.content).not.toContain("run_command")
    expect(explore.content).not.toContain("invoke_subagent")
    expect(explore.content).not.toContain("generate_image")
    expect(explore.content).not.toContain("manage_task")

    const noBridge = managedAgentSpec({ toolPolicy: PermissionPolicy.fromRules([]) })
    expect(noBridge.tools).toContain("run_command")
    expect(noBridge.tools).toContain("invoke_subagent")
    expect(noBridge.tools).toContain("manage_subagents")

    const limited = managedAgentSpec({
      toolPolicy: PermissionPolicy.fromRules([]),
      subagentLimitReached: true,
    })
    expect(limited.tools).not.toContain("invoke_subagent")
    expect(limited.tools).not.toContain("define_subagent")
    expect(limited.tools).not.toContain("manage_subagents")
    expect(limited.tools).toContain("run_command")

    const readDenied = managedAgentSpec({ toolPolicy: denyAllAllow() })
    expect(readDenied.tools).toEqual([])
    expect(readDenied.content).toContain("tools: []")

    const text = managedAgentSpec({ purpose: "text" })
    expect(text.tools).toEqual([])
    expect(text.name).toBe(readDenied.name)
    expect(ANTIGRAVITY_NATIVE_TOOLS).not.toContain("ask_question")
    expect(ANTIGRAVITY_NATIVE_TOOLS).not.toContain("swarm")
  })

  test("writes deterministic atomic agent definitions for concurrent sessions with different tools", async () => {
    const temp = await tmpdir()
    try {
      const profile = path.join(temp.path, "profile")
      const env = { HOME: profile, USERPROFILE: profile, PATH: process.env.PATH }
      const build = { toolPolicy: PermissionPolicy.fromRules([]), bridgeActive: true, bridgeTools: new Set(["shell", "subagent"]) }
      const explore = {
        toolPolicy: denyAllAllow("read", "shell", "websearch"),
        bridgeActive: true,
        bridgeTools: new Set(["shell", "read", "websearch"]),
      }
      const [preparedBuild, preparedExplore] = await Promise.all([
        prepareManagedAcpLaunch({ command: ["agy", "acp"], env, options: build }),
        prepareManagedAcpLaunch({ command: ["agy", "acp"], env, options: explore }),
      ])
      const repeated = await Promise.all(
        Array.from({ length: 8 }, () =>
          prepareManagedAcpLaunch({
            command: ["agy", "acp"],
            env,
            options: build,
          }),
        ),
      )
      expect(preparedBuild.command).toEqual(["agy", "acp", "--agent", preparedBuild.key])
      expect(preparedExplore.command).toEqual(["agy", "acp", "--agent", preparedExplore.key])
      expect(preparedBuild.key).not.toBe(preparedExplore.key)
      expect(repeated.every((item) => item.key === preparedBuild.key)).toBe(true)
      expect(preparedBuild.metadata).toMatchObject({
        agent: preparedBuild.key,
        inheritMcp: false,
        profileKind: "account",
      })
      expect(preparedBuild.metadata.tools).not.toContain("run_command")

      const agentsDir = path.join(profile, ".gemini", "config", "agents")
      const agentDirs = (await readdir(agentsDir)).sort()
      expect(agentDirs).toEqual([preparedBuild.key, preparedExplore.key].sort())
      for (const dir of agentDirs) {
        expect(await readdir(path.join(agentsDir, dir))).toEqual(["agent.md"])
      }
      const buildFile = await readFile(path.join(agentsDir, preparedBuild.key, "agent.md"), "utf8")
      expect(buildFile).toContain(`name: ${preparedBuild.key}`)
      expect(buildFile).toContain("mainAgent: true")
      expect(buildFile).toContain("inheritMcp: false")
      expect(buildFile).toContain("  - read_file")
      expect(buildFile).not.toContain("run_command")
      const exploreFile = await readFile(path.join(agentsDir, preparedExplore.key, "agent.md"), "utf8")
      expect(exploreFile).toContain("  - read_file")
      expect(exploreFile).not.toContain("  - edit_file")
      expect(exploreFile).not.toContain("  - write_file")
      expect(exploreFile).not.toContain("run_command")
      expect(exploreFile).not.toContain("ask_question")
      expect(exploreFile).not.toContain("swarm")
    } finally {
      await temp[Symbol.asyncDispose]()
    }
  })

  test("fails closed with a clear error and no fallback when agy does not support --agent", async () => {
    const temp = await tmpdir()
    try {
      const profile = path.join(temp.path, "profile")
      const log = path.join(temp.path, "invocations.log")
      const script = path.join(temp.path, "fake-agy.sh")
      await writeFile(
        script,
        `#!/bin/sh\nprintf '%s\n' "$*" >> "${log}"\necho "unknown flag: --agent" >&2\nexit 2\n`,
      )
      await chmod(script, 0o700)
      const env = { HOME: profile, USERPROFILE: profile, PATH: process.env.PATH }
      const client = {
        requestPermission: async () => ({ outcome: { outcome: "cancelled" as const } }),
        sessionUpdate: async () => {},
      }
      await expect(
        connectAntigravity(["/bin/sh", script], temp.path, client, AbortSignal.timeout(10_000), undefined, undefined, env),
      ).rejects.toThrow(
        /managed agent .* failed to start.*--agent and inheritMcp: false support.*unknown flag: --agent/,
      )
      const lines = (await readFile(log, "utf8")).trim().split("\n").filter(Boolean)
      expect(lines).toHaveLength(1)
      expect(lines[0]).toContain("--agent")
    } finally {
      await temp[Symbol.asyncDispose]()
    }
  })
})
