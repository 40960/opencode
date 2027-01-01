import { Provider } from "@opencode/schema/provider"
import type { AcpBackend } from "../../../session/acp/backend.js"
import { antigravityCommand } from "./command.js"
import { connectAntigravity, listAntigravitySessions } from "./connection.js"
import { managedAgentSpec } from "./managed-agent.js"
import { antigravityRoute, recordContextLimit } from "./models.js"
import { resolveAntigravityAccount } from "./profile.js"
import { withTextProfile } from "./text.js"

const MAX_QUOTA_BANNER_LENGTH = 1024
const bannerPrefix = /^⚠\uFE0F?\s+/
const quotaLead = [
  /^(?:(?:Third-party|Allocation|Individual|Team|Enterprise|Workspace|Daily|Weekly|Monthly|Model)\s+)?quota\s+(?:reached|exceeded)$/i,
  /^(?:(?:\d+-hour|Rolling|Daily|Weekly|Monthly|Third-party|Individual|Team|Enterprise|Workspace|Model)\s+){0,3}usage\s+limit\s+(?:reached|exceeded)$/i,
  /^(?:(?:\d+-hour|Rolling|Daily|Weekly|Monthly|Third-party|Individual|Team|Enterprise|Workspace|Model)\s+){1,3}limit\s+(?:reached|exceeded)$/i,
  /^(?:You\s+have|You['’]ve)\s+(?:reached|hit|exhausted)\s+(?:your\s+)?(?:(?:\d+-hour|Rolling|Daily|Weekly|Monthly)\s+)?(?:quota|usage\s+limit|limit)(?:\s+(?:on|for)\s+this\s+(?:model|account|workspace))?$/i,
  /^(?:(?:\d+-hour|Rolling|Daily|Weekly|Monthly)\s+)?(?:quota|usage)\s+(?:reached|exceeded)$/i,
  /^Your\s+AI\s+credits\s+balance\s+is\s+too\s+low(?:\s+to\s+continue)?$/i,
  /^Your\s+organization\s+is\s+out\s+of\s+prepaid\s+AI\s+credits$/i,
  /^Your\s+organization['’]s\s+prepaid\s+balance\s+is\s+insufficient(?:\s+for\s+this\s+request)?$/i,
]
const quotaGuidance = [
  /^Please\s+upgrade\s+your\s+subscription(?:\s+to\s+continue|\s+to\s+increase\s+your\s+(?:quota|limits?)|\s+for\s+higher\s+limits)?$/i,
  /^Switch\s+to\s+Gemini\s+models(?:\s+or\s+wait\s+for\s+your\s+limit\s+to\s+reset)?$/i,
  /^(?:Please\s+)?Switch\s+to\s+Gemini\s+models\s+or\s+upgrade\s+your\s+subscription(?:\s+to\s+(?:increase\s+your\s+(?:quota|limits?)|continue)|\s+for\s+higher\s+limits)?$/i,
  /^Select\s+another\s+model(?:\s+or\s+wait\s+for\s+your\s+limit\s+to\s+reset)?$/i,
  /^Wait\s+for\s+your\s+limit\s+to\s+reset$/i,
  /^Contact\s+your\s+administrator(?:\s+to\s+add\s+(?:more\s+credits|funds))?$/i,
]
const resetSentence = /^Resets\s+in(?:\s+(.*))?$/i
const resetMarker = /\bResets\s+in\b/gi
const trailingReset = /(?:^|\.\s+)Resets\s+in\s+([^\r\n\u2028\u2029]+)$/i
const normalizeBanner = (text: string) => text.trim().replace(/[\r\n\u2028\u2029]+/g, " ")
const durationOnly = /^(?:\d+\s*[dhms]\s*)+$/i
const durationToken = /(\d+)\s*([dhms])/gi
const MAX_SAFE_MS = BigInt(Number.MAX_SAFE_INTEGER)
const durationUnits = {
  d: 86_400_000n,
  h: 3_600_000n,
  m: 60_000n,
  s: 1_000n,
} as const

function parseDurationMs(raw: string): number | undefined {
  const cleaned = raw.trim()
  if (!cleaned || !durationOnly.test(cleaned)) return
  let total = 0n
  const seen = new Set<string>()
  for (const part of cleaned.matchAll(durationToken)) {
    const unit = part[2].toLowerCase()
    if (seen.has(unit) || !(unit in durationUnits)) return
    seen.add(unit)
    total += BigInt(part[1]) * durationUnits[unit as keyof typeof durationUnits]
    if (total > MAX_SAFE_MS) return
  }
  if (total <= 0n) return
  return Number(total)
}

function parseQuotaBanner(text: string) {
  if (text.length > MAX_QUOTA_BANNER_LENGTH) return
  const trimmed = text.trim()
  if (!trimmed) return
  const normalized = normalizeBanner(trimmed)
  const prefix = bannerPrefix.exec(normalized)
  if (!prefix) return
  const body = normalized.slice(prefix[0].length)
  const sentences = body.replace(/\.$/, "").split(/\.\s+/)
  if (!quotaLead.some((pattern) => pattern.test(sentences[0]))) return
  const resets: string[] = []
  let inReset = false
  for (const sentence of sentences.slice(1)) {
    if (!inReset && quotaGuidance.some((pattern) => pattern.test(sentence))) continue
    if (resetSentence.test(sentence)) {
      inReset = true
      resets.push(sentence)
      continue
    }
    return
  }
  const rawDuration =
    resets.length === 1 && [...normalized.matchAll(resetMarker)].length === 1
      ? resetSentence.exec(resets[0])?.[1]
      : undefined
  const retryAfterMs = rawDuration ? parseDurationMs(rawDuration) : undefined
  return retryAfterMs === undefined ? { message: normalized } : { message: normalized, retryAfterMs }
}

export function parseAntigravityQuotaResetMs(text: string): number | undefined {
  if (text.length > MAX_QUOTA_BANNER_LENGTH) return
  const trimmed = text.trim()
  if (!trimmed) return
  const normalized = normalizeBanner(trimmed)
  if ([...normalized.matchAll(resetMarker)].length !== 1) return
  const match = trailingReset.exec(normalized)
  if (!match) return
  return parseDurationMs(match[1].trim().replace(/\.$/, ""))
}

const leadStart =
  /^(?:(?:third(?:-party)?|allocation|individual|team|enterprise|workspace|daily|weekly|monthly|model|quota|usage|you(?:['’](?:ve|re))?|your|rolling|\d+-hour))/i
const guidanceStart =
  /^(?:(?:please|switch|select|wait|contact|to|or|for|upgrade|resets?|reply|try|use|choose))/i
const partialGuidance = /^(?:please|switch|select|wait|contact|to|or|for|upgrade|resets?\s+in?)/i
const leadWordPrefixes = [
  "third-party",
  "allocation",
  "individual",
  "team",
  "enterprise",
  "workspace",
  "daily",
  "weekly",
  "monthly",
  "model",
  "quota",
  "usage",
  "you've",
  "you’ve",
  "you're",
  "you’re",
  "you",
  "your",
  "rolling",
] as const
const guidanceWordPrefixes = [
  "please",
  "switch",
  "select",
  "wait",
  "contact",
  "to",
  "or",
  "for",
  "upgrade",
  "resets",
  "reset",
  "reply",
  "try",
  "use",
  "choose",
] as const
const numericHourPrefix = /^\d+(?:-(?:h(?:o(?:u(?:r)?)?)?)?)?$/i

function startsWithPartialWord(text: string, words: readonly string[]) {
  const first = text.trimStart().split(/\s+/, 1)[0]?.toLowerCase() ?? ""
  if (!first) return true
  return words.some((word) => word.startsWith(first))
}

function couldStartLead(text: string) {
  return leadStart.test(text) || numericHourPrefix.test(text.trimStart().split(/\s+/, 1)[0] ?? "") || startsWithPartialWord(text, leadWordPrefixes)
}

function couldStartGuidance(text: string) {
  return (
    guidanceStart.test(text) ||
    partialGuidance.test(text) ||
    startsWithPartialWord(text, guidanceWordPrefixes)
  )
}

/**
 * Whether text could still become a complete quota banner if more output arrives. Used to withhold a
 * trailing candidate fully before deciding it is a banner, while ordinary warning text flushes as soon as it
 * can no longer match.
 */
export function antigravityQuotaBannerCandidate(text: string): boolean {
  const trimmed = text.trimStart()
  if (!trimmed) return true
  if (trimmed.length > MAX_QUOTA_BANNER_LENGTH) return false
  if (!trimmed.startsWith("⚠")) return false
  let rest = trimmed.slice(1)
  if (rest.startsWith("\uFE0F")) rest = rest.slice(1)
  if (!rest) return true
  if (!/^\s/.test(rest)) return false
  rest = rest.trimStart()
  if (!rest) return true
  if (parseQuotaBanner(trimmed)) return true
  const normalized = normalizeBanner(rest)
  const trailingPeriod = normalized.endsWith(".")
  const sentences = (trailingPeriod ? normalized.slice(0, -1) : normalized).split(/\.\s+/)
  const complete = trailingPeriod ? sentences : sentences.slice(0, -1)
  const partial = trailingPeriod ? undefined : sentences.at(-1)
  let inReset = false
  for (let index = 0; index < complete.length; index++) {
    const sentence = complete[index]!.trim()
    if (index === 0) {
      if (!quotaLead.some((pattern) => pattern.test(sentence))) return false
      continue
    }
    if (!inReset && quotaGuidance.some((pattern) => pattern.test(sentence))) continue
    if (resetSentence.test(sentence)) {
      inReset = true
      continue
    }
    return false
  }
  if (partial === undefined || partial === "") return true
  const tail = partial.trim()
  if (complete.length === 0) return couldStartLead(tail)
  if (!inReset && quotaGuidance.some((pattern) => pattern.test(tail))) return true
  if (resetSentence.test(tail)) return true
  if (inReset && resetSentence.test(tail)) return true
  return couldStartGuidance(tail)
}

export function antigravityOutputError(text: string) {
  return parseQuotaBanner(text)?.message
}

export function antigravityQuotaBanner(text: string) {
  return parseQuotaBanner(text)
}

export const antigravityBackend: AcpBackend.Descriptor = {
  id: Provider.ID.antigravity,
  name: "Antigravity",
  providerID: Provider.ID.antigravity,
  flag: "antigravity",
  command: antigravityCommand,
  launchKey: (context) => managedAgentSpec(context).name,
  withTextProfile,
  connect: connectAntigravity,
  listSessions: listAntigravitySessions,
  resolveAccount: resolveAntigravityAccount,
  systemPromptMeta(initialized, text) {
    const antigravity = initialized.agentCapabilities?._meta?.antigravity
    if (typeof antigravity !== "object" || antigravity === null || !("systemPrompt" in antigravity)) return
    const systemPrompt = antigravity.systemPrompt
    if (
      typeof systemPrompt !== "object" ||
      systemPrompt === null ||
      !("append" in systemPrompt) ||
      systemPrompt.append !== true
    )
      return
    return { antigravity: { systemPrompt: { append: text } } }
  },
  bridgeToolMeta(name, info) {
    if (info?.direct || name === "shell" || name === "subagent") return { "antigravity/alwaysLoad": true }
  },
  async loadTools() {
    const { antigravityTools } = await import("./tools.js")
    return antigravityTools
  },
  resolve(available, model, directory) {
    const routed = antigravityRoute(available, model)
    if (!routed) return
    const info = available.find((item) => item.providerID === model.providerID && item.id === routed.catalogModelID)
    return {
      modelID: routed.modelID,
      ...(routed.effort === undefined ? {} : { effort: routed.effort }),
      limit: info?.limit,
      ...(info ? { modelCost: info.cost } : {}),
      onContextLimit: (size) => recordContextLimit(directory, routed.catalogModelID, size),
    }
  },
  unavailable: (model) =>
    `Model ${model.id}${model.variant ? `#${model.variant}` : ""} is unavailable; check agy and its available models`,
  noticePrefix: "⚠",
  detectQuotaBanner: antigravityQuotaBanner,
  quotaBannerCandidate: antigravityQuotaBannerCandidate,
}
