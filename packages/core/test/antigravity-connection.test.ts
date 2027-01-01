import { expect, test } from "bun:test"
import fs from "node:fs/promises"
import path from "node:path"
import { connectAntigravity } from "../src/plugin/provider/antigravity/connection.js"
import { tmpdir } from "./fixture/tmpdir.js"

const script = `import readline from "node:readline"
const initialModel = process.env.FAKE_AGY_MODEL ?? "model-a"
let model = initialModel
const modelDefaults = {
  "model-a": "medium",
  "model-b": "medium",
  "gemini-4-neon": "high",
  "fresh-reset-model": "medium",
  ...JSON.parse(process.env.FAKE_AGY_DEFAULTS ?? "{}"),
}
let thought = process.env.FAKE_AGY_THOUGHT ?? modelDefaults[model] ?? "medium"
const models = [
  { value: "model-a", name: "Model A" },
  { value: "model-b", name: "Model B" },
  { value: "gemini-4-neon", name: "Gemini 4 Neon" },
  { value: "fresh-reset-model", name: "Fresh Reset Model" },
  ...(process.env.FAKE_AGY_NO_RESET ? [] : [{ value: "plain", name: "Plain" }]),
]
const thoughtValues = ["low", "medium", "high", "max"]
const thoughtChoices = (id) => (id === "plain" ? [] : thoughtValues)
const configOptions = () => [
  { id: "model", name: "Model", category: "model", type: "select", currentValue: model, options: models },
  ...(thoughtChoices(model).length === 0
    ? []
    : [
        {
          id: "thought_level",
          name: "Thinking Level",
          category: "thought_level",
          type: "select",
          currentValue: thought,
          options: thoughtChoices(model).map((value) => ({ value, name: value })),
        },
      ]),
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
  } else if (request.method === "session/resume") {
    send({ id: request.id, result: { configOptions: configOptions() } })
  } else if (request.method === "session/set_config_option") {
    if (request.params.configId === "model") {
      model = request.params.value
      if (model === "plain") {
        thought = ""
      } else if (!thoughtChoices(model).includes(thought)) {
        thought = modelDefaults[model] ?? "medium"
      }
    } else if (request.params.configId === "thought_level") {
      if (!thoughtChoices(model).includes(request.params.value)) {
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

const setup = async (extraEnv: NodeJS.ProcessEnv = {}) => {
  const tmp = await tmpdir("opencode-agy-default-effort-")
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
    ...extraEnv,
  }
  const controller = new AbortController()
  const client = {
    requestPermission: async () => ({ outcome: { outcome: "cancelled" as const } }),
    sessionUpdate: async () => {},
    createElicitation: async () => ({ action: "cancel" as const }),
  }
  const connect = (resume?: { sessionId: string }) =>
    connectAntigravity([process.execPath, agent], tmp.path, client, controller.signal, resume, [], env)
  const close = async (peer: Awaited<ReturnType<typeof connect>>) => {
    await peer.close()
    controller.abort()
  }
  return { tmp, connect, close }
}

const thoughtValue = async (peer: Awaited<ReturnType<Awaited<ReturnType<typeof setup>>["connect"]>>) => {
  const state = await peer.setConfig("mode", "default")
  const thought = state.configOptions.find((entry) => entry.category === "thought_level")
  return thought?.type === "select" ? thought.currentValue : undefined
}

test("selecting the default effort resets a retained explicit thought level", async () => {
  const { tmp, connect, close } = await setup()
  try {
    const peer = await connect()
    try {
      expect(await thoughtValue(peer)).toBe("medium")
      await peer.select("model-a", "max")
      expect(await thoughtValue(peer)).toBe("max")
      await peer.select("model-a")
      expect(await thoughtValue(peer)).toBe("medium")
      await peer.select("model-a", "high")
      expect(await thoughtValue(peer)).toBe("high")
      await peer.select("model-a")
      expect(await thoughtValue(peer)).toBe("medium")
    } finally {
      await close(peer)
    }
  } finally {
    await tmp[Symbol.asyncDispose]()
  }
})

test("cold resume with a lingering max resets to the known model default", async () => {
  const { tmp, connect, close } = await setup({ FAKE_AGY_MODEL: "gemini-4-neon", FAKE_AGY_THOUGHT: "max" })
  try {
    const peer = await connect({ sessionId: "resumed-neon" })
    try {
      expect(await thoughtValue(peer)).toBe("max")
      await peer.select("gemini-4-neon")
      expect(await thoughtValue(peer)).toBe("high")
    } finally {
      await close(peer)
    }
  } finally {
    await tmp[Symbol.asyncDispose]()
  }
})

test("new session keeps the account protocol thought level instead of a hardcoded default", async () => {
  const { tmp, connect, close } = await setup({ FAKE_AGY_MODEL: "gemini-4-neon", FAKE_AGY_THOUGHT: "low" })
  try {
    const peer = await connect()
    try {
      expect(await thoughtValue(peer)).toBe("low")
      await peer.select("gemini-4-neon")
      expect(await thoughtValue(peer)).toBe("low")
    } finally {
      await close(peer)
    }
  } finally {
    await tmp[Symbol.asyncDispose]()
  }
})

test("cold resume keeps the account's own saved default over another account's learned value", async () => {
  const first = await setup({
    FAKE_AGY_MODEL: "model-a",
    FAKE_AGY_DEFAULTS: JSON.stringify({ "fresh-reset-model": "low" }),
  })
  try {
    const peer = await first.connect()
    try {
      await peer.select("fresh-reset-model")
      expect(await thoughtValue(peer)).toBe("low")
    } finally {
      await first.close(peer)
    }
  } finally {
    await first.tmp[Symbol.asyncDispose]()
  }
  const second = await setup({
    FAKE_AGY_MODEL: "fresh-reset-model",
    FAKE_AGY_THOUGHT: "max",
    FAKE_AGY_DEFAULTS: JSON.stringify({ "fresh-reset-model": "high" }),
  })
  try {
    const peer = await second.connect({ sessionId: "resumed-other-account" })
    try {
      expect(await thoughtValue(peer)).toBe("max")
      await peer.select("fresh-reset-model")
      expect(await thoughtValue(peer)).toBe("high")
    } finally {
      await second.close(peer)
    }
  } finally {
    await second.tmp[Symbol.asyncDispose]()
  }
})

test("cold resume without a Default option resets lingering max without a reset model", async () => {
  const known = await setup({
    FAKE_AGY_MODEL: "gemini-4-neon",
    FAKE_AGY_THOUGHT: "max",
    FAKE_AGY_NO_RESET: "1",
  })
  try {
    const peer = await known.connect({ sessionId: "resumed-no-reset-neon" })
    try {
      expect(await thoughtValue(peer)).toBe("max")
      await peer.select("gemini-4-neon")
      expect(await thoughtValue(peer)).toBe("high")
    } finally {
      await known.close(peer)
    }
  } finally {
    await known.tmp[Symbol.asyncDispose]()
  }
  const unknown = await setup({
    FAKE_AGY_MODEL: "fresh-reset-model",
    FAKE_AGY_THOUGHT: "max",
    FAKE_AGY_NO_RESET: "1",
  })
  try {
    const peer = await unknown.connect({ sessionId: "resumed-no-reset-unknown" })
    try {
      expect(await thoughtValue(peer)).toBe("max")
      await peer.select("fresh-reset-model")
      expect(await thoughtValue(peer)).toBe("medium")
    } finally {
      await unknown.close(peer)
    }
  } finally {
    await unknown.tmp[Symbol.asyncDispose]()
  }
})

test("cold resume resets through a thoughtless model when no default is known", async () => {
  const { tmp, connect, close } = await setup({
    FAKE_AGY_MODEL: "fresh-reset-model",
    FAKE_AGY_THOUGHT: "max",
  })
  try {
    const peer = await connect({ sessionId: "resumed-new-model" })
    try {
      expect(await thoughtValue(peer)).toBe("max")
      await peer.select("fresh-reset-model")
      expect(await thoughtValue(peer)).toBe("medium")
    } finally {
      await close(peer)
    }
  } finally {
    await tmp[Symbol.asyncDispose]()
  }
})
