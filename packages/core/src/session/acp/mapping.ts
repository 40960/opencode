import { createHash } from "node:crypto"
import { Provider } from "@opencode/schema/provider"
import { Schema } from "effect"
import type { SessionMessage } from "../message.js"

export const Mapping = Schema.Struct({
  sessionId: Schema.String,
  cursor: Schema.String,
  accountKey: Schema.optionalKey(Schema.String),
})
export type Mapping = typeof Mapping.Type

/**
 * Persisted association between an OpenCode session and a pre-existing external ACP session.
 * Unlike ordinary recovery checkpoints, an external binding strictly resumes its bound ID
 * and never falls back to creating a replacement ACP session.
 */
export const ExternalBinding = Schema.Struct({
  backendID: Schema.String,
  providerID: Schema.String,
  sessionId: Schema.String,
  cwd: Schema.String,
  workspaceID: Schema.optionalKey(Schema.String),
  accountKey: Schema.optionalKey(Schema.String),
  title: Schema.optionalKey(Schema.String),
})
export type ExternalBinding = typeof ExternalBinding.Type

export const ExternalMetadata = Schema.Struct({
  backendID: Schema.String,
  backendName: Schema.optionalKey(Schema.String),
  providerID: Schema.optionalKey(Schema.String),
  sessionId: Schema.String,
  cwd: Schema.optionalKey(Schema.String),
  workspaceID: Schema.optionalKey(Schema.String),
  accountKey: Schema.optionalKey(Schema.String),
})
export type ExternalMetadata = typeof ExternalMetadata.Type

export const externalBindingKey = (sessionID: string) => `acp-external:${sessionID}`

export const externalTargetKey = (
  backendID: string,
  cwd: string,
  sessionId: string,
  accountKey?: string,
  workspaceID?: string,
) =>
  `acp-external-target:${JSON.stringify([backendID, cwd, sessionId, accountKey ?? "", workspaceID ?? ""])}`

/** Opaque per-backend account context token passed from session listing to open so account switches fail closed. */
export const accountContextToken = (backendID: string, accountKey?: string) =>
  createHash("sha256")
    .update(JSON.stringify([backendID, accountKey ?? ""]))
    .digest("hex")
    .slice(0, 32)

/**
 * Strips session-owned `acpExternal` metadata when creating independent child or forked sessions,
 * preserving unrelated host policy metadata without falsely marking children as externally attached.
 */
export function withoutExternalMetadata(
  metadata: Record<string, Schema.Json> | undefined,
): Record<string, Schema.Json> | undefined {
  if (!metadata || !("acpExternal" in metadata)) return metadata
  const { acpExternal: _, ...rest } = metadata
  return Object.keys(rest).length > 0 ? rest : undefined
}

export const PendingInput = Schema.Struct({
  firstID: Schema.String,
  eligibleID: Schema.optionalKey(Schema.String),
})
export type PendingInput = typeof PendingInput.Type

export const Checkpoint = Schema.Struct({
  sessionId: Schema.String,
  openCodeSessionID: Schema.String,
  cwd: Schema.String,
  legacy: Schema.Boolean,
  prefix: Schema.String,
  reply: Schema.String,
  cursor: Schema.String,
  mcpInstructions: Schema.optionalKey(Schema.String),
  runtimeInstructions: Schema.optionalKey(Schema.String),
  accountKey: Schema.optionalKey(Schema.String),
  // Absent on checkpoints written before peers could mirror OpenCode's agent mode.
  agentMode: Schema.optionalKey(Schema.Boolean),
})

export const backendOf = (message: SessionMessage.Assistant) => {
  const backend = message.native?.acpBackend ?? message.metadata?.acpBackend
  if (typeof backend === "string") return backend
  if (message.model.providerID === Provider.ID.antigravity && Schema.is(Checkpoint)(message.native?.acp))
    return Provider.ID.antigravity
}

export const mappingPrefix = (sessionID: string) => `acp:${JSON.stringify(sessionID)}:`
export const legacyMappingKey = (sessionID: string) => `${Provider.ID.antigravity}:${sessionID}`

// Kept outside the transcript so rewinding cannot make an older checkpoint current.
export const mappingKey = (sessionID: string, backend: string) =>
  backend === Provider.ID.antigravity ? legacyMappingKey(sessionID) : `${mappingPrefix(sessionID)}${backend}`

// Uses the same prefix so deleting a session removes any pending ACP recovery marker automatically.
export const pendingKey = (sessionID: string) => `${mappingPrefix(sessionID)}$pending`
