import type { Credential } from "@opencode/schema/credential"
import { IntegrationMethodID } from "@opencode/schema/integration-id"
import { execFile } from "node:child_process"
import os from "node:os"
import path from "node:path"

export const METHOD_ID = IntegrationMethodID.make("antigravity-profile")

const AUTH_STATUS_TIMEOUT_MS = 10_000

export function resolveHome(raw: unknown): string | undefined {
  if (typeof raw !== "string") return undefined
  const trimmed = raw.trim()
  if (!trimmed) return undefined
  if (trimmed === "~") return os.homedir()
  if (trimmed.startsWith("~/") || trimmed.startsWith("~\\")) return path.join(os.homedir(), trimmed.slice(2))
  return path.resolve(trimmed)
}

export function profileEnv(
  home: string | undefined,
  base: NodeJS.ProcessEnv = process.env,
): NodeJS.ProcessEnv | undefined {
  if (!home) return undefined
  return {
    ...base,
    HOME: home,
    ...(process.platform === "win32" ? { USERPROFILE: home } : {}),
  }
}

export function resolveAntigravityAccount(
  credential: { readonly id: string; readonly value: Credential.Value } | undefined,
) {
  if (!credential) return undefined
  if (credential.value.type !== "external" || credential.value.methodID !== METHOD_ID) return undefined
  const home = resolveHome(credential.value.metadata?.home)
  const env = profileEnv(home)
  return {
    key: credential.id,
    ...(env ? { env } : {}),
  }
}

function shellQuote(value: string) {
  return `'${value.replaceAll("'", "'\\''")}'`
}

export function loginCommand(home: string | undefined) {
  if (!home) return "agy login"
  if (process.platform === "win32") return `set "USERPROFILE=${home}" && agy login`
  return `HOME=${shellQuote(home)} agy login`
}

export async function checkAuthStatus(
  command: readonly [string, ...string[]],
  env: NodeJS.ProcessEnv | undefined,
  signal: AbortSignal,
): Promise<{ readonly signedIn: boolean; readonly message?: string }> {
  return new Promise((resolve) => {
    const child = execFile(
      command[0],
      ["login", "--status"],
      {
        env: env ?? process.env,
        timeout: AUTH_STATUS_TIMEOUT_MS,
        signal,
        windowsHide: true,
      },
      (error, stdout, stderr) => {
        if (!error) {
          resolve({ signedIn: true })
          return
        }
        const output = (stderr || stdout || error.message).trim()
        resolve({ signedIn: false, ...(output ? { message: output } : {}) })
      },
    )
    child.stdin?.end()
  })
}
