import { expect, test } from "bun:test"
import fs from "node:fs/promises"
import path from "node:path"
import { connectAntigravity } from "../src/plugin/provider/antigravity/connection.js"
import { tmpdir } from "./fixture/tmpdir.js"

const script = `import readline from "node:readline"
let model = "model-a"
let thought = "medium"
const models = [
  { value: "model-a", name: "Model A" },
  { value: "model-b", name: "Model B" },
]
const thoughtValues = ["low", "medium", "high", "max"]
const configOptions = () => [
  { id: "model", name: "Model", category: "model", type: "select", currentValue: model, options: models },
  {
    id: "thought_level",
    name: "Thinking Level",
    category: "thought_level",
    type: "select",
    currentValue: thought,
    options: thoughtValues.map((value) => ({ value, name: value })),
  },
  {
    id: "mode",
    name: "Mode",
    category: "mode",
    type: "select",
    currentValue: "default",
    options: [
      { value: "default", name: "Default" },
      { value: "plan", name: "Plan" },
    ],
  },
]
const send = (message) => process.stdout.write(JSON.stringify({ jsonrpc: "2.0", ...message }) + "\\n")
for await (const line of readline.createInterface({ input: process.stdin })) {
  if (!line.trim()) continue
  const request = JSON.parse(line)
  if (request.method === "initialize") {
    send({
      id: request.id,
      result: {
        protocolVersion: 1,
        agentCapabilities: { sessionCapabilities: { resume: {} } },
      },
    })
  } else if (request.method === "session/new") {
    send({ id: request.id, result: { sessionId: "effort-session", configOptions: configOptions() } })
  } else if (request.method === "session/set_config_option") {
    if (request.params.configId === "model") {
      model = request.params.value
    } else if (request.params.configId === "thought_level") {
      if (!thoughtValues.includes(request.params.value)) {
        send({
          id: request.id,
          error: { code: -32602, message: "Thinking level not offered" },
        })
        continue
      }
      thought = request.params.value
    }
    send({ id: request.id, result: { configOptions: configOptions() } })
  } else if (request.id !== undefined) {
    send({ id: request.id, error: { code: -32601, message: "Method not found" } })
  }
}
`

test("selecting the default effort resets a retained explicit thought level", async () => {
  await using tmp = await tmpdir("opencode-agy-default-effort-")
  const agent = path.join(tmp.path, "agent.mjs")
  await fs.writeFile(agent, script)
  const home = path.join(tmp.path, "home")
  await fs.mkdir(home, { recursive: true })
  const env: NodeJS.ProcessEnv = {
    ...process.env,
    HOME: home,
    USERPROFILE: home,
    XDG_CONFIG_HOME: path.join(home, ".config"),
    XDG_DATA_HOME: path.join(home, ".local", "share"),
    XDG_CACHE_HOME: path.join(home, ".cache"),
    XDG_STATE_HOME: path.join(home, ".local", "state"),
    AGY_CLI_FORCE_FILE_TOKEN_STORAGE: "true",
  }
  const controller = new AbortController()
  const client = {
    requestPermission: async () => ({ outcome: { outcome: "cancelled" as const } }),
    sessionUpdate: async () => {},
    createElicitation: async () => ({ action: "cancel" as const }),
  }
  const peer = await connectAntigravity(
    [process.execPath, agent],
    tmp.path,
    client,
    controller.signal,
    undefined,
    [],
    env,
  )
  const thoughtValue = async () => {
    const state = await peer.setConfig("mode", "default")
    const thought = state.configOptions.find((entry) => entry.category === "thought_level")
    return thought?.type === "select" ? thought.currentValue : undefined
  }
  try {
    expect(await thoughtValue()).toBe("medium")
    await peer.select("model-a", "max")
    expect(await thoughtValue()).toBe("max")
    await peer.select("model-a")
    expect(await thoughtValue()).toBe("medium")
    await peer.select("model-a", "high")
    expect(await thoughtValue()).toBe("high")
    await peer.select("model-a")
    expect(await thoughtValue()).toBe("medium")
  } finally {
    await peer.close()
    controller.abort()
  }
})
