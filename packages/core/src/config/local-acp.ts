import type { Document, Entry } from "@opencode/schema/config"
import type { ConfigProvider } from "@opencode/schema/config/provider"
import { ConfigIntegration } from "./integration.js"

/** True only for trusted local config documents, excluding remote integration and well-known sources. */
export function isTrustedLocalConfig(entry: Entry): entry is Document {
  return (
    entry.type === "document" &&
    !(entry instanceof ConfigIntegration.Document) &&
    !(entry instanceof ConfigIntegration.WellKnownDocument)
  )
}

/**
 * Extracts trusted server-side ACP launch configurations from local config documents.
 * Launch commands and environment variables are never serialized in public `Provider.Info`
 * (`/api/provider`); raw config entries remain subject to the `/api/config` trust boundary.
 */
export function localConfiguredAcp(entries: readonly Entry[]): ReadonlyMap<string, ConfigProvider.Acp> {
  const launchers = new Map<string, ConfigProvider.Acp>()
  for (const entry of entries) {
    if (!isTrustedLocalConfig(entry)) continue
    for (const [providerID, item] of Object.entries(entry.info.providers ?? {})) {
      // ACP checkpoint keys share their suffix with the recovery records in session/acp/mapping.ts.
      if (providerID === "$pending" || providerID === "$unsent-steer" || providerID === "$retry-boundary") continue
      if (item.acp !== undefined) {
        launchers.set(providerID, {
          command: [...item.acp.command],
          ...(item.acp.env ? { env: { ...item.acp.env } } : {}),
        })
      }
    }
  }
  return launchers
}
