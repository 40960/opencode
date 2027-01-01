import { describe, expect, test } from "bun:test"
import fs from "node:fs/promises"
import path from "node:path"
import { connect } from "../src/session/acp/connection.js"
import { tmpdir } from "./fixture/tmpdir"

async function fakeAgent(dir: string, mode: "normal" | "error" | "hang" | "unsupported" | "cancel") {
  const script = path.join(dir, "fake-acp.ts")
  const log = path.join(dir, "events.log")
  await fs.writeFile(
    script,
    `import fs from "node:fs"
import readline from "node:readline"
const mode = ${JSON.stringify(mode)}
const log = ${JSON.stringify(log)}
let pendingPrompt: string | number | undefined
const record = (line: string) => fs.appendFileSync(log, line + "\\n")
const send = (body: unknown) => process.stdout.write(JSON.stringify({ jsonrpc: "2.0", ...body }) + "\\n")
for await (const line of readline.createInterface({ input: process.stdin })) {
  if (!line.trim()) continue
  const request = JSON.parse(line)
  const reply = (result: unknown) => send({ id: request.id, result })
  record("method:" + request.method)
  switch (request.method) {
    case "initialize":
      reply({
        protocolVersion: 1,
        agentCapabilities: mode === "unsupported" ? {} : { sessionCapabilities: { close: {} } },
      })
      break
    case "session/new":
      reply({ sessionId: "close-session" })
      break
    case "session/prompt":
      if (mode === "cancel") {
        pendingPrompt = request.id
        break
      }
      reply({ stopReason: "end_turn" })
      break
    case "session/cancel":
      record("cancel:" + request.params?.sessionId)
      if (pendingPrompt !== undefined) {
        send({ id: pendingPrompt, result: { stopReason: "cancelled" } })
        pendingPrompt = undefined
      }
      break
    case "session/close":
      record("close:" + request.params?.sessionId)
      if (mode === "normal" || mode === "cancel") reply({})
      else if (mode === "error") send({ id: request.id, error: { code: -32000, message: "close failed" } })
      break
    default:
      send({ id: request.id, error: { code: -32601, message: "Method not found" } })
  }
}
`,
  )
  return { script, log }
}

const client = {
  requestPermission: async () => ({ outcome: { outcome: "cancelled" as const } }),
  sessionUpdate: async () => {},
  createElicitation: async () => ({ action: "cancel" as const }),
}

async function events(log: string) {
  return (await fs.readFile(log, "utf8")).trim().split("\n").filter(Boolean)
}

describe("ACP connection close", () => {
  test("closes the ACP session before killing the process and is idempotent under concurrent calls", async () => {
    await using tmp = await tmpdir()
    const { script, log } = await fakeAgent(tmp.path, "normal")
    const peer = await connect(
      [process.execPath, script],
      tmp.path,
      client,
      new AbortController().signal,
    )
    const closed = peer.closed
    await Promise.all([peer.close(), peer.close(), peer.close()])
    await peer.close()
    await closed.catch(() => {})
    const recorded = await events(log)
    expect(recorded.filter((line) => line === "close:close-session")).toHaveLength(1)
    const closeIndex = recorded.indexOf("close:close-session")
    expect(closeIndex).toBeGreaterThan(recorded.indexOf("method:session/new"))
  })

  test("continues process teardown when session/close fails", async () => {
    await using tmp = await tmpdir()
    const { script, log } = await fakeAgent(tmp.path, "error")
    const peer = await connect(
      [process.execPath, script],
      tmp.path,
      client,
      new AbortController().signal,
    )
    const started = Date.now()
    await peer.close()
    expect(Date.now() - started).toBeLessThan(1_500)
    expect(await events(log)).toContain("close:close-session")
  })

  test("bounds a hung session/close and still terminates the process group", async () => {
    await using tmp = await tmpdir()
    const { script, log } = await fakeAgent(tmp.path, "hang")
    const peer = await connect(
      [process.execPath, script],
      tmp.path,
      client,
      new AbortController().signal,
    )
    const started = Date.now()
    await peer.close()
    const elapsed = Date.now() - started
    expect(elapsed).toBeGreaterThanOrEqual(1_500)
    expect(elapsed).toBeLessThan(4_000)
    expect(await events(log)).toContain("close:close-session")
  })

  test("aborting the connection signal during a prompt cancels, confirms, closes the session, and reaps the process", async () => {
    await using tmp = await tmpdir()
    const { script, log } = await fakeAgent(tmp.path, "cancel")
    const controller = new AbortController()
    const peer = await connect([process.execPath, script], tmp.path, client, controller.signal)
    const pending = peer.prompt([{ type: "text", text: "wait for stop" }])
    for (let index = 0; index < 200; index++) {
      const recorded = await fs.readFile(log, "utf8").catch(() => "")
      if (recorded.includes("method:session/prompt")) break
      await new Promise((resolve) => setTimeout(resolve, 5))
    }
    const started = Date.now()
    controller.abort(new Error("Stop"))
    await expect(pending).resolves.toEqual({ stopReason: "cancelled" })
    await peer.close()
    expect(Date.now() - started).toBeLessThan(4_000)
    const recorded = await events(log)
    const promptIndex = recorded.indexOf("method:session/prompt")
    const cancelIndex = recorded.indexOf("method:session/cancel")
    const closeIndex = recorded.indexOf("close:close-session")
    expect(promptIndex).toBeGreaterThanOrEqual(0)
    expect(cancelIndex).toBeGreaterThan(promptIndex)
    expect(closeIndex).toBeGreaterThan(cancelIndex)
  })

  test("does not send session/close when the agent does not advertise it", async () => {
    await using tmp = await tmpdir()
    const { script, log } = await fakeAgent(tmp.path, "unsupported")
    const peer = await connect(
      [process.execPath, script],
      tmp.path,
      client,
      new AbortController().signal,
    )
    await peer.close()
    expect(await events(log)).not.toContain("close:close-session")
  })
})
