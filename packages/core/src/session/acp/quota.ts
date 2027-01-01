import type { AcpBackend } from "./backend.js"

const MAX_ERROR_DEPTH = 6
const MAX_ERROR_STRING = 64 * 1024
const MAX_BANNER_CANDIDATE = 1024
const PREFIXED_ERROR_HEADER =
  /^(?:ACP agent exited \([^)\r\n]+\)|ACP setup failed|ACP session listing failed|Cannot start ACP agent|Antigravity [^:\r\n]+ failed|(?:JSON-)?RPC (?:error|failed|request failed)|session\/[a-z_]+ failed):\s+$/

type BannerDetector = Pick<AcpBackend.Descriptor, "detectQuotaBanner"> &
  Partial<Pick<AcpBackend.Descriptor, "noticePrefix">>

function detectBannerLines(
  detect: (text: string) => AcpBackend.QuotaBanner | undefined,
  raw: string,
  prefix?: string,
  options?: { readonly allowPrefixed?: boolean },
) {
  const marker = prefix ?? "⚠"
  const lines = raw.split(/\r\n|\r|\n|\u2028|\u2029/)
  for (let index = 0; index < lines.length; index++) {
    // A banner must open its own line (allowing indentation/BOM), never start mid-sentence.
    let start = lines[index]!.replace(/^[ \t]*\uFEFF?/, "")
    if (!start.startsWith(marker) && options?.allowPrefixed) {
      let markerIndex = start.indexOf(marker)
      while (markerIndex > 0) {
        if (PREFIXED_ERROR_HEADER.test(start.slice(0, markerIndex))) {
          start = start.slice(markerIndex)
          break
        }
        markerIndex = start.indexOf(marker, markerIndex + 1)
      }
    }
    if (!start.startsWith(marker)) continue
    let candidate = start
    let best = detect(candidate)
    for (let next = index + 1; next < lines.length; next++) {
      const extended = `${candidate}\n${lines[next]}`
      if (extended.trim().length > MAX_BANNER_CANDIDATE) break
      candidate = extended
      const found = detect(candidate)
      if (found) {
        best = found
        continue
      }
      if (best) break
    }
    if (best) return best
  }
  return undefined
}

/** Finds a complete quota banner at any line boundary of a longer text, ignoring ordinary prose. */
export function detectQuotaBannerInText(backend: BannerDetector, text: string): AcpBackend.QuotaBanner | undefined {
  const detect = backend.detectQuotaBanner
  if (!detect || !text.trim() || text.length > MAX_ERROR_STRING) return undefined
  return detectBannerLines(detect, text, backend.noticePrefix)
}

/**
 * Finds a provider quota banner inside an ACP JSON-RPC error, Error message, or structured data value.
 * Only complete banners recognized by the backend match; ordinary text mentioning quotas does not.
 */
export function detectQuotaInError(backend: BannerDetector, cause: unknown): AcpBackend.QuotaBanner | undefined {
  const detect = backend.detectQuotaBanner
  if (!detect) return undefined
  const seen = new Set<unknown>()
  const checkText = (raw: string, depth: number): AcpBackend.QuotaBanner | undefined => {
    if (!raw.trim() || raw.length > MAX_ERROR_STRING) return undefined
    const found = detectBannerLines(detect, raw, backend.noticePrefix, { allowPrefixed: true })
    if (found) return found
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
