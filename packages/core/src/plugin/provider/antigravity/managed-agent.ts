import { createHash, randomBytes } from "node:crypto"
import { lstat, mkdir, readdir, readFile, readlink, realpath, rename, rmdir, stat, symlink, unlink, writeFile } from "node:fs/promises"
import os from "node:os"
import path from "node:path"
import { PermissionPolicy } from "../../../permission/policy.js"
import { isPreparedTextProfileEnv } from "./profile.js"

export const ANTIGRAVITY_NATIVE_TOOLS = [
  "read_file",
  "edit_file",
  "write_file",
  "run_command",
  "manage_task",
  "update_steps",
  "send_message",
  "schedule",
  "invoke_subagent",
  "define_subagent",
  "manage_subagents",
  "search_web",
  "read_url_content",
  "run_workflow",
  "generate_image",
] as const

const TOOL_POLICY_ACTIONS: Readonly<Record<string, readonly string[]>> = {
  read_file: ["read"],
  edit_file: ["edit"],
  write_file: ["edit"],
  run_command: ["shell", "execute"],
  manage_task: ["manage_task"],
  update_steps: ["update_steps"],
  send_message: ["send_message"],
  schedule: ["schedule"],
  invoke_subagent: ["subagent"],
  define_subagent: ["subagent"],
  manage_subagents: ["subagent"],
  search_web: ["websearch"],
  read_url_content: ["webfetch"],
  run_workflow: ["run_workflow"],
  generate_image: ["generate_image", "edit"],
}

const MANAGED_BODY =
  "OpenCode managed Antigravity ACP agent. Follow the active session instructions and use OpenCode host tools only through the session MCP bridge when provided."

export interface ManagedAgentOptions {
  readonly purpose?: "session" | "text" | "restricted"
  readonly toolPolicy?: PermissionPolicy.Policy
  readonly bridgeTools?: ReadonlySet<string>
  readonly originalToolNames?: ReadonlySet<string>
  readonly subagentLimitReached?: boolean
}

export interface ManagedAgentSpec {
  readonly name: string
  readonly tools: readonly string[]
  readonly content: string
}

export interface ManagedLaunchMetadata {
  readonly [key: string]: unknown
  readonly agent: string
  readonly inheritMcp: false
  readonly tools: readonly string[]
  readonly toolNames: string
  readonly profileKind: "account" | "isolated" | "text"
}

export interface PreparedManagedLaunch {
  readonly command: readonly [string, ...string[]]
  readonly env: NodeJS.ProcessEnv
  readonly key: string
  readonly metadata: ManagedLaunchMetadata
}

function selectTools(options: ManagedAgentOptions): string[] {
  if ((options.purpose ?? "session") !== "session") return []
  const denied = (action: string) =>
    options.toolPolicy !== undefined && PermissionPolicy.isActionDenied(options.toolPolicy, action)
  const hasBridgeTool = (name: string) =>
    options.bridgeTools?.has(name) === true || options.originalToolNames?.has(name) === true
  return ANTIGRAVITY_NATIVE_TOOLS.filter((tool) => {
    if (tool === "run_command" && (hasBridgeTool("shell") || hasBridgeTool("execute"))) return false
    // When OpenCode's image tool is bridged, let the model call it once with OpenCode's model and
    // permission checks instead of keeping agy's same-named native tool beside it.
    if (tool === "generate_image" && (hasBridgeTool("generate_image") || hasBridgeTool("image_generate"))) return false
    if (
      (tool === "invoke_subagent" || tool === "define_subagent" || tool === "manage_subagents") &&
      (hasBridgeTool("subagent") || options.subagentLimitReached === true)
    )
      return false
    const actions = TOOL_POLICY_ACTIONS[tool]
    return actions === undefined || !actions.some((action) => denied(action))
  })
}

export function managedAgentSpec(options: ManagedAgentOptions): ManagedAgentSpec {
  const tools = selectTools(options)
  const canonical = [...tools].sort()
  const hash = createHash("sha256")
    .update(JSON.stringify({ version: 1, mainAgent: true, inheritMcp: false, tools: canonical, body: MANAGED_BODY }))
    .digest("hex")
  const name = `opencode-acp-${hash.slice(0, 16)}`
  const lines = [
    "---",
    `name: ${name}`,
    "description: OpenCode managed ACP agent with workspace MCP inheritance disabled",
    "mainAgent: true",
    "inheritMcp: false",
    ...(tools.length === 0 ? ["tools: []"] : ["tools:", ...tools.map((tool) => `  - ${tool}`)]),
    "---",
    "",
    MANAGED_BODY,
    "",
  ]
  return { name, tools, content: lines.join("\n") }
}

function homeFromEnv(env: NodeJS.ProcessEnv): string | undefined {
  const raw =
    process.platform === "win32"
      ? (env.USERPROFILE ?? env.HOME)
      : (env.HOME ?? env.USERPROFILE)
  const trimmed = raw?.trim()
  return trimmed && path.isAbsolute(trimmed) ? path.resolve(trimmed) : undefined
}

// Mirrors packages/util/src/global-roots.ts (XDG_DATA_HOME, else <home>/.local/share) so Windows
// and every platform resolve the same OpenCode data root as Global.Path.data.
function dynamicDataRoot(env: NodeJS.ProcessEnv): string {
  const home = homeFromEnv(env) ?? path.resolve(os.homedir())
  const data = env.XDG_DATA_HOME || (home ? path.join(home, ".local", "share") : undefined)
  if (!data) throw new Error("Cannot resolve the OpenCode data directory for Antigravity managed profiles")
  return path.join(data, "opencode")
}

async function ensureDirectory(directory: string, mode = 0o700): Promise<void> {
  const info = await lstat(directory).catch((error: NodeJS.ErrnoException) => {
    if (error.code === "ENOENT") return undefined
    throw error
  })
  if (info !== undefined) {
    if (info.isSymbolicLink() || !info.isDirectory()) {
      throw new Error(`Antigravity managed profile path is not a regular directory: ${directory}`)
    }
    return
  }
  await mkdir(directory, { recursive: true, mode })
}

async function ensureConfigFile(file: string, contents: string): Promise<void> {
  const existing = await lstat(file).catch((error: NodeJS.ErrnoException) => {
    if (error.code === "ENOENT") return undefined
    throw error
  })
  if (existing !== undefined) {
    if (existing.isSymbolicLink() || !existing.isFile()) {
      throw new Error(`Antigravity managed profile file is not a regular file: ${path.basename(file)}`)
    }
    return
  }
  await writeFile(file, contents, { flag: "wx", mode: 0o600 }).catch((error: NodeJS.ErrnoException) => {
    if (error.code !== "EEXIST") throw error
  })
}

async function ensureEmptyMarker(file: string): Promise<void> {
  await ensureConfigFile(file, "")
}

async function sourceProfileAppHome(sourceHome: string): Promise<string | undefined> {
  const app = path.join(sourceHome, ".gemini", "antigravity-cli")
  const info = await lstat(app).catch((error: NodeJS.ErrnoException) => {
    if (error.code === "ENOENT") return undefined
    throw error
  })
  if (info === undefined) return undefined
  if (info.isSymbolicLink()) {
    const target = path.resolve(path.dirname(app), await readlink(app))
    const resolved = await realpath(target).catch(() => target)
    const targetInfo = await stat(resolved).catch(() => undefined)
    if (!targetInfo?.isDirectory()) throw new Error("Antigravity source application directory is unavailable")
    return resolved
  }
  if (!info.isDirectory()) throw new Error("Antigravity source application directory is unavailable")
  return app
}

async function ensureProfileLink(link: string, target: string): Promise<void> {
  const existing = await lstat(link).catch((error: NodeJS.ErrnoException) => {
    if (error.code === "ENOENT") return undefined
    throw error
  })
  if (existing !== undefined) {
    if (existing.isDirectory()) {
      // A private app directory may exist from an earlier launch where the source app dir was absent.
      // Promote it to the shared link only while it is still empty; otherwise keep its private state.
      const entries = await readdir(link)
      if (entries.length > 0) return
      await rmdir(link)
      await symlink(target, link, process.platform === "win32" ? "junction" : "dir")
      return
    }
    if (!existing.isSymbolicLink()) {
      throw new Error("Antigravity managed profile application link is not a symlink")
    }
    const actual = path.resolve(path.dirname(link), await readlink(link))
    if (actual === target) return
    const [resolvedActual, resolvedTarget] = await Promise.all([
      realpath(actual).catch(() => actual),
      realpath(target).catch(() => target),
    ])
    if (resolvedActual !== resolvedTarget) {
      throw new Error("Antigravity managed profile application link points to a different profile")
    }
    return
  }
  await symlink(target, link, process.platform === "win32" ? "junction" : "dir").catch((error: NodeJS.ErrnoException) => {
    if (error.code !== "EEXIST") throw error
  })
}

async function deriveIsolatedProfile(sourceEnv: NodeJS.ProcessEnv): Promise<{
  readonly home: string
  readonly env: NodeJS.ProcessEnv
}> {
  const sourceHome = homeFromEnv(sourceEnv)
  if (!sourceHome) throw new Error("Antigravity source profile home is unavailable")
  const canonicalSourceHome = await realpath(sourceHome).catch(() => sourceHome)
  const sourceApp = await sourceProfileAppHome(canonicalSourceHome)
  const key = createHash("sha256")
    .update(JSON.stringify(["antigravity-acp-home-v1", canonicalSourceHome]))
    .digest("hex")
    .slice(0, 16)
  const home = path.join(dynamicDataRoot(sourceEnv), "antigravity-profiles", `acp-home-${key}`)
  const gemini = path.join(home, ".gemini")
  const config = path.join(gemini, "config")
  const tmp = path.join(home, "tmp")
  await ensureDirectory(home)
  await ensureDirectory(gemini)
  await ensureDirectory(config)
  await ensureDirectory(tmp)
  await ensureConfigFile(path.join(config, ".migrated"), "")
  await ensureConfigFile(path.join(config, "config.json"), "{}")
  const sourceMarker = await lstat(path.join(canonicalSourceHome, ".gemini", "antigravity-unified-session")).catch(
    (error: NodeJS.ErrnoException) => {
      if (error.code === "ENOENT") return undefined
      throw error
    },
  )
  if (sourceMarker?.isFile()) await ensureEmptyMarker(path.join(gemini, "antigravity-unified-session"))
  if (sourceApp !== undefined) await ensureProfileLink(path.join(gemini, "antigravity-cli"), sourceApp)
  const env: NodeJS.ProcessEnv = {
    ...sourceEnv,
    HOME: home,
    USERPROFILE: home,
    AGY_CLI_DISABLE_AUTO_UPDATE: sourceEnv.AGY_CLI_DISABLE_AUTO_UPDATE ?? "true",
    TMPDIR: tmp,
    TMP: tmp,
    TEMP: tmp,
    XDG_RUNTIME_DIR: tmp,
    XDG_CONFIG_HOME: path.join(home, ".config"),
    XDG_CACHE_HOME: path.join(home, ".cache"),
    XDG_DATA_HOME: path.join(home, ".local", "share"),
    XDG_STATE_HOME: path.join(home, ".local", "state"),
    APPDATA: path.join(home, "AppData", "Roaming"),
    LOCALAPPDATA: path.join(home, "AppData", "Local"),
  }
  return { home, env }
}

async function writeManagedAgentFile(home: string, spec: ManagedAgentSpec): Promise<void> {
  const gemini = path.join(home, ".gemini")
  const config = path.join(gemini, "config")
  const agents = path.join(config, "agents")
  await ensureDirectory(config)
  await ensureDirectory(agents)
  const directory = path.join(agents, spec.name)
  await ensureDirectory(directory)
  const target = path.join(directory, "agent.md")
  const targetInfo = await lstat(target).catch((error: NodeJS.ErrnoException) => {
    if (error.code === "ENOENT") return undefined
    throw error
  })
  if (targetInfo !== undefined && (targetInfo.isSymbolicLink() || !targetInfo.isFile())) {
    throw new Error("Antigravity managed agent definition target is not a regular file")
  }
  const existing = targetInfo === undefined ? undefined : await readFile(target, "utf8")
  if (existing === spec.content) return
  const temporary = path.join(
    directory,
    `.agent.md.${process.pid}.${randomBytes(6).toString("hex")}.tmp`,
  )
  await writeFile(temporary, spec.content, { flag: "wx", mode: 0o600 })
  try {
    await rename(temporary, target)
  } catch (error) {
    await unlink(temporary).catch(() => {})
    throw error
  }
}

export async function prepareManagedAcpLaunch(input: {
  readonly command: readonly [string, ...string[]]
  readonly env?: NodeJS.ProcessEnv
  readonly options?: ManagedAgentOptions
}): Promise<PreparedManagedLaunch> {
  // Never fall back to an unrestricted session tool set when launch context is missing:
  // non-session/diagnostic launches get an explicit empty-tools managed agent instead.
  const options = input.options ?? { purpose: "restricted" as const }
  const spec = managedAgentSpec(options)
  let env: NodeJS.ProcessEnv
  let home: string
  let profileKind: ManagedLaunchMetadata["profileKind"]
  if (input.env !== undefined) {
    const existingHome = homeFromEnv(input.env)
    if (!existingHome) throw new Error("Antigravity profile home is unavailable")
    home = existingHome
    env = input.env
    profileKind = isPreparedTextProfileEnv(input.env) ? "text" : "account"
  } else {
    const derived = await deriveIsolatedProfile(process.env)
    home = derived.home
    env = derived.env
    profileKind = "isolated"
  }
  await writeManagedAgentFile(home, spec)
  return {
    command: [...input.command, "--agent", spec.name],
    env,
    key: spec.name,
    metadata: {
      agent: spec.name,
      inheritMcp: false,
      tools: spec.tools,
      toolNames: spec.tools.join(","),
      profileKind,
    },
  }
}
