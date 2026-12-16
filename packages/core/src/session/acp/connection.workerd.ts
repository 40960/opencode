import path from "node:path"
import type { Connect, ListSessions, ShutdownProcess, SpawnProcess } from "./connection.js"

// workerd cannot spawn local ACP processes, and the Antigravity plugin skips itself there.
export const supported = false
export const processStart = async (_pid: number): Promise<string | undefined> => undefined

export const spawnProcess: SpawnProcess = () => {
  throw new Error("ACP processes are unavailable on the workerd runtime")
}

export const shutdownProcess: ShutdownProcess = async () => {
  throw new Error("ACP processes are unavailable on the workerd runtime")
}

export const connect: Connect = async () => {
  throw new Error("ACP connections are unavailable on the workerd runtime")
}

export const listSessions: ListSessions = async () => {
  throw new Error("ACP connections are unavailable on the workerd runtime")
}

export function canonicalPath(directory: string) {
  return path.resolve(directory)
}
