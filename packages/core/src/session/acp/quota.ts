import type { AcpBackend } from "./backend.js"

const MAX_ERROR_DEPTH = 6
const MAX_ERROR_STRING = 64 * 1024

/**
 * Finds a provider quota banner inside an ACP JSON-RPC error, Error message, or structured data value.
 * Only complete banners recognized by the backend match; ordinary text mentioning quotas does not.
 */
export function detectQuotaInError(
  backend: Pick<AcpBackend.Descriptor, "detectQuotaBanner">,
  cause: unknown,
): AcpBackend.QuotaBanner | undefined {
  const detect = backend.detectQuotaBanner
  if (!detect) return undefined
  const seen = new Set<unknown>()
  const checkText = (raw: string, depth: number): AcpBackend.QuotaBanner | undefined => {
    if (!raw.trim() || raw.length > MAX_ERROR_STRING) return undefined
    const direct = detect(raw)
    if (direct) return direct
    for (const line of raw.split(/\r?\n/)) {
      const trimmed = line.trim()
      if (!trimmed) continue
      const marker = trimmed.indexOf("⚠")
      const candidate = marker > 0 ? trimmed.slice(marker) : trimmed
      const found = detect(candidate)
      if (found) return found
    }
    const first = raw.indexOf("{")
    const last = raw.lastIndexOf("}")
    if (first >= 0 && last > first) {
      const parsed = parseJson(raw.slice(first, last + 1))
      if (parsed !== undefined) {
        const nested = walk(parsed, depth + 1)
        if (nested) return nested
      }
    }
    const firstArray = raw.indexOf("[")
    const lastArray = raw.lastIndexOf("]")
    if (firstArray >= 0 && lastArray > firstArray) {
      const parsed = parseJson(raw.slice(firstArray, lastArray + 1))
      if (parsed !== undefined) {
        const nested = walk(parsed, depth + 1)
        if (nested) return nested
      }
    }
    return undefined
  }
  const walk = (value: unknown, depth: number): AcpBackend.QuotaBanner | undefined => {
    if (value === null || value === undefined || depth > MAX_ERROR_DEPTH) return undefined
    if (typeof value === "string") return checkText(value, depth)
    if (typeof value !== "object" && typeof value !== "function") return undefined
    if (seen.has(value)) return undefined
    seen.add(value)
    if (value instanceof Error) {
      const fromMessage = checkText(value.message, depth)
      if (fromMessage) return fromMessage
      const fromName = checkText(value.name, depth)
      if (fromName) return fromName
    }
    if (Array.isArray(value)) {
      for (const item of value) {
        const found = walk(item, depth + 1)
        if (found) return found
      }
      return undefined
    }
    const record = value as Record<string, unknown>
    const keys = [
      "message",
      "data",
      "error",
      "detail",
      "details",
      "body",
      "response",
      "cause",
      "stderr",
      "stdout",
      "output",
      "description",
      "text",
      "reason",
      "content",
    ]
    for (const key of keys) {
      if (!(key in record)) continue
      const found = walk(record[key], depth + 1)
      if (found) return found
    }
    for (const key of Object.keys(record)) {
      if (keys.includes(key)) continue
      const found = walk(record[key], depth + 1)
      if (found) return found
    }
    return undefined
  }
  return walk(cause, 0)
}

function parseJson(text: string): unknown {
  try {
    return JSON.parse(text)
  } catch {
    return undefined
  }
}

export function quotaErrorText(quota: AcpBackend.QuotaBanner) {
  return typeof quota === "string" ? { message: quota } : quota
}
