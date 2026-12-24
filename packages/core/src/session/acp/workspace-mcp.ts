import { readFile } from "node:fs/promises"
import path from "node:path"
import { Option, Schema } from "effect"
import { isRecord } from "@opencode/util/record"

const decodeWorkspaceMcpJson = Schema.decodeUnknownOption(Schema.fromJsonString(Schema.Unknown))

/** Reads agent-local MCP server names without relying on Bun-only filesystem APIs. */
export async function workspaceMcpServerNames(cwd: string): Promise<ReadonlySet<string> | undefined> {
  const raw = await readFile(path.join(cwd, ".agents", "mcp_config.json"), "utf8").catch(() => undefined)
  if (!raw) return undefined
  const parsed = Option.getOrUndefined(decodeWorkspaceMcpJson(raw))
  if (!isRecord(parsed) || !isRecord(parsed.mcpServers)) return undefined
  const names = Object.keys(parsed.mcpServers)
  return names.length > 0 ? new Set(names) : undefined
}
