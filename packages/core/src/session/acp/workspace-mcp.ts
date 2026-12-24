import { readFile, readdir } from "node:fs/promises"
import path from "node:path"
import { Option, Schema } from "effect"
import { isRecord } from "@opencode/util/record"

const decodeWorkspaceMcpJson = Schema.decodeUnknownOption(Schema.fromJsonString(Schema.Unknown))

async function readServerNames(file: string): Promise<readonly string[]> {
  const raw = await readFile(file, "utf8").catch(() => undefined)
  if (!raw) return []
  const parsed = Option.getOrUndefined(decodeWorkspaceMcpJson(raw))
  if (!isRecord(parsed) || !isRecord(parsed.mcpServers)) return []
  return Object.keys(parsed.mcpServers)
}

/** Reads agent-local MCP server names without relying on Bun-only filesystem APIs. */
export async function workspaceMcpServerNames(cwd: string): Promise<ReadonlySet<string> | undefined> {
  const names = new Set(await readServerNames(path.join(cwd, ".agents", "mcp_config.json")))
  const plugins = path.join(cwd, ".agents", "plugins")
  const entries = await readdir(plugins, { withFileTypes: true }).catch(() => [])
  const pluginNames = await Promise.all(
    entries
      .filter((entry) => entry.isDirectory())
      .map((entry) => readServerNames(path.join(plugins, entry.name, "mcp_config.json"))),
  )
  for (const servers of pluginNames) {
    for (const server of servers) names.add(server)
  }
  return names.size > 0 ? names : undefined
}
