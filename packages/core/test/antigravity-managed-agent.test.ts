import { describe, expect, test } from "bun:test"
import { chmod, lstat, mkdir, readdir, readFile, symlink, writeFile } from "node:fs/promises"
import path from "node:path"
import { PermissionPolicy } from "../src/permission/policy.js"
import { connectAntigravity } from "../src/plugin/provider/antigravity/connection.js"
import { managedAgentLaunchLog } from "../src/session/acp/turn.js"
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
  test("trims native tools from actual bridge tools and permission policy while excluding ask_question and swarm", () => {
    const build = managedAgentSpec({
      toolPolicy: PermissionPolicy.fromRules([]),
      bridgeTools: new Set(["shell", "subagent", "skill"]),
    })
    expect(build.name).toMatch(/^opencode-acp-[0-9a-f]{16}$/)
    expect(build.tools).toContain("read_file")
    expect(build.tools).toContain("edit_file")
    expect(build.tools).toContain("write_file")
    expect(build.tools).toContain("manage_task")
    expect(build.tools).toContain("search_web")
    expect(build.tools).toContain("read_url_content")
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

    const shellBridgeOnly = managedAgentSpec({
      toolPolicy: PermissionPolicy.fromRules([]),
      bridgeTools: new Set(["shell", "skill"]),
    })
    expect(shellBridgeOnly.tools).not.toContain("run_command")
    expect(shellBridgeOnly.tools).toContain("invoke_subagent")
    expect(shellBridgeOnly.tools).toContain("define_subagent")
    expect(shellBridgeOnly.tools).toContain("manage_subagents")

    const subagentBridgeOnly = managedAgentSpec({
      toolPolicy: PermissionPolicy.fromRules([]),
      bridgeTools: new Set(["subagent"]),
    })
    expect(subagentBridgeOnly.tools).toContain("run_command")
    expect(subagentBridgeOnly.tools).not.toContain("invoke_subagent")
    expect(subagentBridgeOnly.tools).not.toContain("define_subagent")
    expect(subagentBridgeOnly.tools).not.toContain("manage_subagents")

    const explore = managedAgentSpec({
      toolPolicy: denyAllAllow("read", "shell", "webfetch", "websearch"),
      bridgeTools: new Set(["shell", "read", "webfetch", "websearch"]),
    })
    expect(explore.tools).toEqual(["read_file", "search_web", "read_url_content"])
    expect(explore.content).not.toContain("edit_file")
    expect(explore.content).not.toContain("write_file")
    expect(explore.content).not.toContain("run_command")
    expect(explore.content).not.toContain("invoke_subagent")
    expect(explore.content).not.toContain("generate_image")
    expect(explore.content).not.toContain("manage_task")

    // An image model bridged by OpenCode replaces agy's same-named native tool instead of duplicating it.
    const imageBridged = managedAgentSpec({
      toolPolicy: PermissionPolicy.fromRules([]),
      bridgeTools: new Set(["generate_image"]),
    })
    expect(imageBridged.tools).not.toContain("generate_image")
    expect(imageBridged.tools).toContain("read_file")
    const imageDenied = managedAgentSpec({
      toolPolicy: PermissionPolicy.fromRules([{ action: "generate_image", resource: "*", effect: "deny" }]),
      bridgeTools: new Set(["generate_image"]),
    })
    expect(imageDenied.tools).not.toContain("generate_image")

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

    // OpenCode's write tool uses the "edit" permission action; a deny on "write" alone does not trim it.
    const writeDeniedOnly = managedAgentSpec({
      toolPolicy: PermissionPolicy.fromRules([{ action: "write", resource: "*", effect: "deny" }]),
    })
    expect(writeDeniedOnly.tools).toContain("edit_file")
    expect(writeDeniedOnly.tools).toContain("write_file")
    const webfetchDenied = managedAgentSpec({
      toolPolicy: PermissionPolicy.fromRules([{ action: "webfetch", resource: "*", effect: "deny" }]),
    })
    expect(webfetchDenied.tools).not.toContain("read_url_content")
    expect(webfetchDenied.tools).toContain("search_web")

    const webfetchAllowed = managedAgentSpec({
      toolPolicy: PermissionPolicy.fromRules([
        { action: "*", resource: "*", effect: "deny" },
        { action: "webfetch", resource: "*", effect: "allow" },
      ]),
    })
    expect(webfetchAllowed.tools).toEqual(["read_url_content"])

    const editDenied = managedAgentSpec({
      toolPolicy: PermissionPolicy.fromRules([{ action: "edit", resource: "*", effect: "deny" }]),
    })
    expect(editDenied.tools).toContain("read_file")
    expect(editDenied.tools).not.toContain("edit_file")
    expect(editDenied.tools).not.toContain("write_file")
    expect(editDenied.tools).not.toContain("generate_image")

    const readDenied = managedAgentSpec({ toolPolicy: denyAllAllow() })
    expect(readDenied.tools).toEqual([])
    expect(readDenied.content).toContain("tools: []")

    const text = managedAgentSpec({ purpose: "text" })
    expect(text.tools).toEqual([])
    expect(text.name).toBe(readDenied.name)
    expect(managedAgentSpec({ purpose: "restricted" }).tools).toEqual([])
    expect(ANTIGRAVITY_NATIVE_TOOLS).toContain("read_url_content")
    expect(ANTIGRAVITY_NATIVE_TOOLS).not.toContain("ask_question")
    expect(ANTIGRAVITY_NATIVE_TOOLS).not.toContain("swarm")
  })

  test("writes deterministic atomic agent definitions for concurrent sessions with different tools", async () => {
    const temp = await tmpdir()
    try {
      const profile = path.join(temp.path, "profile")
      const env = { HOME: profile, USERPROFILE: profile, PATH: process.env.PATH }
      const build = { toolPolicy: PermissionPolicy.fromRules([]), bridgeTools: new Set(["shell", "subagent"]) }
      const explore = {
        toolPolicy: denyAllAllow("read", "shell", "websearch"),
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

  test("rejects a symlinked managed agent target and never uses an unrestricted context-free fallback", async () => {
    const temp = await tmpdir()
    try {
      const profile = path.join(temp.path, "profile")
      const victim = path.join(temp.path, "victim.txt")
      await writeFile(victim, "VICTIM_DATA")
      const spec = managedAgentSpec({ purpose: "text" })
      const directory = path.join(profile, ".gemini", "config", "agents", spec.name)
      await mkdir(directory, { recursive: true })
      const target = path.join(directory, "agent.md")
      await symlink(victim, target)
      await expect(
        prepareManagedAcpLaunch({
          command: ["agy", "acp"],
          env: { HOME: profile, USERPROFILE: profile, PATH: process.env.PATH },
          options: { purpose: "text" },
        }),
      ).rejects.toThrow("not a regular file")
      expect(await readFile(victim, "utf8")).toBe("VICTIM_DATA")
      expect((await lstat(target)).isSymbolicLink()).toBe(true)

      const fallback = await prepareManagedAcpLaunch({
        command: ["agy", "acp"],
        env: { HOME: path.join(temp.path, "fallback"), USERPROFILE: path.join(temp.path, "fallback"), PATH: process.env.PATH },
      })
      expect(fallback.metadata.tools).toEqual([])
      expect(fallback.metadata.toolNames).toBe("")
      const fallbackFile = await readFile(
        path.join(temp.path, "fallback", ".gemini", "config", "agents", fallback.key, "agent.md"),
        "utf8",
      )
      expect(fallbackFile).toContain("tools: []")
      expect(fallbackFile).not.toContain("run_command")
      expect(fallbackFile).not.toContain("invoke_subagent")
    } finally {
      await temp[Symbol.asyncDispose]()
    }
  })

  test("derives an isolated profile without modifying a default source HOME that lacks an app directory", async () => {
    const temp = await tmpdir()
    const original = {
      HOME: process.env.HOME,
      USERPROFILE: process.env.USERPROFILE,
      XDG_DATA_HOME: process.env.XDG_DATA_HOME,
      LOCALAPPDATA: process.env.LOCALAPPDATA,
    }
    try {
      const sourceHome = path.join(temp.path, "source-home")
      await mkdir(sourceHome, { recursive: true })
      process.env.HOME = sourceHome
      process.env.USERPROFILE = sourceHome
      process.env.XDG_DATA_HOME = ""
      process.env.LOCALAPPDATA = path.join(temp.path, "local-app-data")
      const prepared = await prepareManagedAcpLaunch({ command: ["agy", "acp"], options: { purpose: "text" } })
      const derivedHome = prepared.env.HOME
      expect(derivedHome).toBeString()
      if (!derivedHome) return
      expect(path.relative(sourceHome, derivedHome)).toBe(
        path.join(".local", "share", "opencode", "antigravity-profiles", path.basename(derivedHome)),
      )
      expect(path.basename(derivedHome)).toMatch(/^acp-home-[0-9a-f]{16}$/)
      expect(await readdir(sourceHome)).not.toContain(".gemini")
      const derivedApp = path.join(derivedHome, ".gemini", "antigravity-cli")
      await expect(lstat(derivedApp)).rejects.toThrow()
      expect(await readdir(path.join(derivedHome, ".gemini", "config", "agents", prepared.key))).toEqual([
        "agent.md",
      ])
    } finally {
      for (const [key, value] of Object.entries(original)) {
        if (value === undefined) delete process.env[key]
        else process.env[key] = value
      }
      await temp[Symbol.asyncDispose]()
    }
  })

  test("labels resumed external sessions as retaining their original agent instead of claiming active isolation", () => {
    const launch = {
      agent: "opencode-acp-0123456789abcdef",
      inheritMcp: false,
      tools: ["read_file"],
      toolNames: "read_file",
      profileKind: "isolated",
      systemPromptAppend: true,
      routingOffered: true,
    }
    const active = managedAgentLaunchLog({ sessionID: "ses_test", resumedExternal: false, launch })
    expect(active.message).toBe("Antigravity ACP managed agent active")
    expect(active.fields).toMatchObject({ agent: launch.agent, inheritMcp: false, toolNames: "read_file" })
    const resumed = managedAgentLaunchLog({ sessionID: "ses_test", resumedExternal: true, launch })
    expect(resumed.message).toBe("Antigravity ACP external session resumed with managed launch profile")
    expect(resumed.fields).toMatchObject({
      requestedAgent: launch.agent,
      sessionAction: "resume",
      resumedExternal: true,
      originalSessionAgentRetained: true,
      isolationRetroactiveGuarantee: false,
    })
    expect(resumed.fields).not.toHaveProperty("inheritMcp")
    expect(resumed.fields).not.toHaveProperty("tools")
  })

  test("keeps managed errors fail-closed while distinguishing missing --agent support from auth and timeout failures", async () => {
    const temp = await tmpdir()
    try {
      const profile = path.join(temp.path, "profile")
      const env = { HOME: profile, USERPROFILE: profile, PATH: process.env.PATH }
      const client = {
        requestPermission: async () => ({ outcome: { outcome: "cancelled" as const } }),
        sessionUpdate: async () => {},
      }
      const makeScript = async (name: string, stderr: string, code = 2) => {
        const script = path.join(temp.path, name)
        await writeFile(
          script,
          `#!/bin/sh
echo "${stderr}" >&2
exit ${code}
`,
        )
        await chmod(script, 0o700)
        return script
      }
      const unknownFlag = await makeScript("unknown-flag.sh", "unknown flag: --agent")
      await expect(
        connectAntigravity([unknownFlag], temp.path, client, AbortSignal.timeout(10_000), undefined, undefined, env),
      ).rejects.toThrow(/requires agy with --agent and inheritMcp: false support.*unknown flag: --agent/)

      const unknownComponent = await makeScript(
        "unknown-component.sh",
        "unknown component: tool swarm not found in registry",
      )
      await expect(
        connectAntigravity(
          [unknownComponent],
          temp.path,
          client,
          AbortSignal.timeout(10_000),
          undefined,
          undefined,
          env,
        ),
      ).rejects.toThrow(/requires agy with --agent and inheritMcp: false support.*unknown component/)

      const authFailure = await makeScript("auth.sh", "authentication required: invalid session token", 1)
      const authRejected = connectAntigravity(
        [authFailure],
        temp.path,
        client,
        AbortSignal.timeout(10_000),
        undefined,
        undefined,
        env,
      )
      await expect(authRejected).rejects.toThrow(/Antigravity ACP failed to start with managed agent "/)
      await expect(authRejected).rejects.not.toThrow(/requires agy with --agent/)
      await expect(authRejected).rejects.toThrow(/authentication required/)

      const slow = path.join(temp.path, "slow.sh")
      await writeFile(slow, `#!/bin/sh\nsleep 5\n`)
      await chmod(slow, 0o700)
      const timeoutRejected = connectAntigravity(
        [slow],
        temp.path,
        client,
        AbortSignal.timeout(100),
        undefined,
        undefined,
        env,
      )
      await expect(timeoutRejected).rejects.toThrow(/Antigravity ACP failed to start with managed agent "/)
      await expect(timeoutRejected).rejects.not.toThrow(/requires agy with --agent/)
      await expect(timeoutRejected).rejects.toThrow(/ACP setup timed out/)
    } finally {
      await temp[Symbol.asyncDispose]()
    }
  })
})
