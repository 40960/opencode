import type { AvailableCommand } from "@agentclientprotocol/sdk"
import type { Command } from "@opencode/schema/command"
import { isRecord } from "@opencode/util/record"
import type { SessionSchema } from "../schema.js"

const registry = new Map<string, readonly Command.AdvertisedCommand[]>()

function metadata(value: unknown): Record<string, unknown> | undefined {
  if (!isRecord(value)) return undefined
  return Object.fromEntries(Object.entries(value))
}

export function normalizeAdvertisedCommands(
  commands: readonly AvailableCommand[],
): Command.AdvertisedCommand[] {
  const result: Command.AdvertisedCommand[] = []
  for (const command of commands) {
    if (typeof command?.name !== "string" || command.name.length === 0) continue
    const description = typeof command.description === "string" ? command.description : ""
    const input = command.input
    const meta = metadata(command._meta)
    const hint = isRecord(input) && typeof input.hint === "string" ? input.hint : undefined
    const inputMeta = isRecord(input) ? metadata(input._meta) : undefined
    result.push({
      name: command.name,
      description,
      ...(hint === undefined ? {} : { input: { hint, ...(inputMeta ? { _meta: inputMeta } : {}) } }),
      ...(meta ? { _meta: meta } : {}),
    })
  }
  return result
}

export function setAdvertisedCommands(
  sessionID: SessionSchema.ID,
  commands: readonly Command.AdvertisedCommand[],
) {
  registry.set(sessionID, commands)
}

export function clearAdvertisedCommands(sessionID: SessionSchema.ID) {
  registry.delete(sessionID)
}

export function getAdvertisedCommands(sessionID: SessionSchema.ID): readonly Command.AdvertisedCommand[] {
  return registry.get(sessionID) ?? []
}
