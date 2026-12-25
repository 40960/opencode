import { describe, expect } from "bun:test"
import path from "node:path"
import { Context, Effect, Exit, Layer, Scope } from "effect"
import type { ChildProcess } from "effect/process"
import { AI } from "@opencode/ai/effect"
import { TestLLM } from "@opencode/ai/testing"
import { Model } from "@opencode/schema/model"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { Global } from "@opencode/util/global"
import { Agent } from "../src/agent.js"
import { Bus } from "../src/bus.js"
import { Database } from "../src/database/database.js"
import { EnvSecret } from "../src/env-secret.js"
import { AppNodeBuilder } from "../src/effect/app-node-builder.js"
import { LayerNodePlatform } from "../src/effect/app-node-platform.js"
import { Environment } from "../src/environment/index.js"
import { Watcher } from "../src/filesystem/watcher.js"
import { LocationServiceMap } from "../src/location-service-map.js"
import { Plugin } from "../src/plugin.js"
import { Provider } from "../src/provider.js"
import { antigravityTools } from "../src/plugin/provider/antigravity/tools.js"
import { PersistentPty } from "@opencode/core/persistent-pty"
import { AbsolutePath } from "../src/schema.js"
import { Session } from "../src/session.js"
import { AcpBackend } from "../src/session/acp/backend.js"
import { PROJECT_INSTRUCTIONS_REMOVED } from "../src/session/acp/history.js"
import { SessionCwd } from "../src/session/cwd.js"
import { SessionExecution } from "../src/session/execution.js"
import { SessionInbox } from "../src/session/inbox.js"
import { InstructionEntry } from "../src/session/instruction-entry.js"
import { SessionMessageTable } from "../src/session/sql.js"
import { eq } from "drizzle-orm"
import { Shell } from "../src/shell.js"
import { recordingEnvironmentLayer } from "./fixture/environment.js"
import { tempGlobalLayer } from "./fixture/global.js"
import { offlineModels } from "./fixture/models.js"
import { fakeDaemon } from "./fixture/persistent-pty-daemon.js"
import { tmpdirScoped } from "./fixture/tmpdir.js"
import { testEffect } from "./lib/effect.js"

const liveIt = testEffect(tempGlobalLayer)

describe("ACP instructions parity (global, project, cwd, live update/removal, compaction, security)", () => {
  liveIt.live("deduplicates across resume, pushes live updates and removals, tracks dynamic cwd, and excludes non-portable security sources", () =>
    Effect.gen(function* () {
      const daemon = yield* fakeDaemon()
      const root = (yield* tmpdirScoped()).path
      const data = path.join(root, "data")
      const configDir = path.join(root, "config")
      const global = Global.layerWith({
        data,
        cache: path.join(root, "cache"),
        config: configDir,
        state: path.join(root, "state"),
        tmp: path.join(root, "tmp"),
        bin: path.join(root, "cache", "bin"),
        log: path.join(data, "log"),
        repos: path.join(data, "repos"),
      })
      const project = (yield* tmpdirScoped()).path
      const externalCwd = (yield* tmpdirScoped()).path
      const customRuleFile = path.join(project, "custom-rules.md")

      yield* Effect.promise(async () => {
        await Bun.write(path.join(configDir, "AGENTS.md"), "GLOBAL_AGENTS_MARKER_1")
        await Bun.write(path.join(project, "AGENTS.md"), "PROJECT_AGENTS_MARKER_1")
        await Bun.write(customRuleFile, "CUSTOM_RULE_MARKER_1")
        await Bun.write(path.join(externalCwd, "AGENTS.md"), "DYNAMIC_CWD_AGENTS_MARKER")
        await Bun.write(
          path.join(project, "opencode.json"),
          JSON.stringify({ instructions: [customRuleFile], experimental: { machines: true } }),
        )
      })

      const database = yield* Layer.build(Database.layer())
      const llm = yield* Layer.build(TestLLM.layer({ fallback: TestLLM.text("Done", "done") }))
      const spawns: ChildProcess.Command[] = []
      const PROVIDER_ID = Provider.ID.make("acp-inst-parity")
      const MODEL_ID = Model.ID.make("acp-inst-model")
      const prompts: Array<{ cwd: string; sessionId: string; text: string }> = []
      let peerCount = 0

      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Instructions Parity ACP",
        providerID: PROVIDER_ID,
        command: ["unused"],
        loadTools: async () => antigravityTools,
        resolve: () => ({}),
        connect: async (_command, cwd, client, _signal, resume) => {
          const sessionId = resume?.sessionId ?? `acp_inst_${++peerCount}`
          return {
            sessionId,
            mcpServers: [],
            image: false,
            closed: new Promise<void>(() => {}),
            prompt: async (blocks, written) => {
              written?.()
              const text = blocks.map((block) => (block.type === "text" ? block.text : `[${block.type}]`)).join("\n")
              prompts.push({ cwd, sessionId, text })
              await client.sessionUpdate({
                sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  content: { type: "text", text: `ok-${prompts.length}` },
                },
              })
              return { stopReason: "end_turn" }
            },
            cancel: async () => {},
            close: async () => {},
          }
        },
      }

      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const runtime = yield* Layer.buildWithScope(
        AppNodeBuilder.build(
          LayerNode.group([
            Bus.node,
            EnvSecret.node,
            PersistentPty.node,
            Shell.daemonNode,
            Session.node,
            SessionExecution.node,
            SessionInbox.node,
            InstructionEntry.node,
            LocationServiceMap.node,
          ]),
          [
            Global.node.replace(global),
            Database.node.replace(Layer.succeedContext(database)),
            LayerNodePlatform.aiClient.replace(Layer.succeedContext(Context.pick(AI.Service)(llm))),
            PersistentPty.node.replace(PersistentPty.configured(daemon.options)),
            Environment.node.replace(recordingEnvironmentLayer(spawns)),
            Watcher.node.replace(Watcher.configured({ enabled: false })),
            AcpBackend.node.replace(AcpBackend.layer([backend])),
            offlineModels,
          ],
        ),
        scope,
      )
      const sessions = Context.get(runtime, Session.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "ACP instructions parity",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        permissions: [{ action: "skill", resource: "*", effect: "deny" }],
      })
      const services = Context.get(runtime, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: PROVIDER_ID, name: "Instructions Parity ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          }),
        ),
      ).pipe(Effect.provide(services), Scope.provide(scope))
      yield* Agent.Service.use((agents) =>
        agents.transform((editor) => {
          editor.update(Agent.ID.make("agent-a"), (agent) => {
            agent.name = Agent.Name.make("Agent A")
            agent.mode = "primary"
            agent.system = "AGENT_A_PROMPT_MARKER"
          })
          editor.update(Agent.ID.make("agent-b"), (agent) => {
            agent.name = Agent.Name.make("Agent B")
            agent.mode = "primary"
            agent.system = "AGENT_B_PROMPT_MARKER"
          })
        }),
      ).pipe(Effect.provide(services), Scope.provide(scope))

      // Register a synthetic secret to verify core/secrets never leaks into ACP instructions.
      yield* EnvSecret.Service.use((secrets) =>
        secrets.set({
          name: EnvSecret.Name.make("SYNTHETIC_ACP_SECRET_NAME"),
          value: "synthetic-secret-value-never-leak",
          scope: "global",
        }),
      ).pipe(Effect.provide(runtime))

      // Turn 1: fresh session injects global, project, configured rules, and agent-a prompt once.
      yield* sessions.switchAgent({ sessionID: session.id, agent: Agent.ID.make("agent-a") })
      yield* sessions.prompt({ sessionID: session.id, text: "turn 1" })
      yield* sessions.wait(session.id)
      expect(prompts).toHaveLength(1)
      expect(prompts[0].text).toContain("GLOBAL_AGENTS_MARKER_1")
      expect(prompts[0].text).toContain("PROJECT_AGENTS_MARKER_1")
      expect(prompts[0].text).toContain("CUSTOM_RULE_MARKER_1")
      expect(prompts[0].text).toContain("AGENT_A_PROMPT_MARKER")
      // Non-portable security/environment sources must not leak into ACP project instructions.
      expect(prompts[0].text).not.toContain("SYNTHETIC_ACP_SECRET_NAME")
      expect(prompts[0].text).not.toContain("synthetic-secret-value-never-leak")
      expect(prompts[0].text).not.toContain("core/secrets")
      expect(prompts[0].text).not.toContain("core/machines")

      // Turn 2: unchanged rules are deduplicated on the live/resumed peer; switching to agent-b replaces agent-a.
      yield* sessions.switchAgent({ sessionID: session.id, agent: Agent.ID.make("agent-b") })
      yield* sessions.prompt({ sessionID: session.id, text: "turn 2" })
      yield* sessions.wait(session.id)
      expect(prompts).toHaveLength(2)
      expect(prompts[1].sessionId).toBe(prompts[0].sessionId)
      expect(prompts[1].text).not.toContain("GLOBAL_AGENTS_MARKER_1")
      expect(prompts[1].text).not.toContain("PROJECT_AGENTS_MARKER_1")
      expect(prompts[1].text).toContain("AGENT_B_PROMPT_MARKER")
      expect(prompts[1].text).not.toContain("AGENT_A_PROMPT_MARKER")

      // Turn 3: updating API instruction entry pushes updated instructions onto the live/resumed peer.
      yield* InstructionEntry.Service.use((entries) =>
        entries.put({ sessionID: session.id, key: InstructionEntry.Key.make("live-rule"), value: "LIVE_API_RULE_V1" }),
      ).pipe(Effect.provide(runtime))
      yield* sessions.prompt({ sessionID: session.id, text: "turn 3" })
      yield* sessions.wait(session.id)
      expect(prompts).toHaveLength(3)
      expect(prompts[2].sessionId).toBe(prompts[0].sessionId)
      expect(prompts[2].text).toContain("LIVE_API_RULE_V1")
      expect(prompts[2].text).toContain("They replace any OpenCode project instructions")

      // Turn 4: dynamic cwd move outside original location rebuilds peer at new cwd and injects core/cwd-instructions.
      const db = Context.get(database, Database.Service).db
      yield* SessionCwd.write(db, session.id, {
        absolute: AbsolutePath.make(externalCwd),
        environment: { id: Environment.localID },
      })
      yield* sessions.prompt({ sessionID: session.id, text: "turn 4" })
      yield* sessions.wait(session.id)
      expect(prompts).toHaveLength(4)
      expect(prompts[3].cwd).toBe(externalCwd)
      expect(prompts[3].sessionId).not.toBe(prompts[0].sessionId)
      expect(prompts[3].text).toContain("DYNAMIC_CWD_AGENTS_MARKER")

      // Turn 5: removing cwd AGENTS.md and API instruction pushes updated instructions without removed entries.
      yield* Effect.promise(async () => {
        await Bun.file(path.join(externalCwd, "AGENTS.md")).delete()
      })
      yield* InstructionEntry.Service.use((entries) =>
        entries.remove({ sessionID: session.id, key: InstructionEntry.Key.make("live-rule") }),
      ).pipe(Effect.provide(runtime))
      yield* sessions.prompt({ sessionID: session.id, text: "turn 5" })
      yield* sessions.wait(session.id)
      expect(prompts).toHaveLength(5)
      expect(prompts[4].sessionId).toBe(prompts[3].sessionId)
      expect(prompts[4].text).toContain("They replace any OpenCode project instructions")
      expect(prompts[4].text).not.toContain("DYNAMIC_CWD_AGENTS_MARKER")
      expect(prompts[4].text).not.toContain("LIVE_API_RULE_V1")

      // Turn 6: after compaction, instructions are refreshed once on the rebuilt peer and deduplicated on turn 7.
      yield* Effect.promise(() => Bun.write(path.join(externalCwd, "AGENTS.md"), "POST_COMPACT_CWD_RULE"))
      yield* sessions.compact({ sessionID: session.id })
      yield* sessions.wait(session.id)
      const beforePostCompact = prompts.length
      yield* sessions.prompt({ sessionID: session.id, text: "turn 6" })
      yield* sessions.wait(session.id)
      expect(prompts).toHaveLength(beforePostCompact + 1)
      expect(prompts[beforePostCompact].text).toContain("POST_COMPACT_CWD_RULE")

      yield* sessions.prompt({ sessionID: session.id, text: "turn 7" })
      yield* sessions.wait(session.id)
      expect(prompts).toHaveLength(beforePostCompact + 2)
      expect(prompts[beforePostCompact + 1].text).not.toContain("POST_COMPACT_CWD_RULE")
    }),
  )

  liveIt.live("sends PROJECT_INSTRUCTIONS_REMOVED once when all instructions disappear and re-sends when re-added on live peer", () =>
    Effect.gen(function* () {
      const daemon = yield* fakeDaemon()
      const root = (yield* tmpdirScoped()).path
      const data = path.join(root, "data")
      const global = Global.layerWith({
        data,
        cache: path.join(root, "cache"),
        config: path.join(root, "config"),
        state: path.join(root, "state"),
        tmp: path.join(root, "tmp"),
        bin: path.join(root, "cache", "bin"),
        log: path.join(data, "log"),
        repos: path.join(data, "repos"),
      })
      const project = (yield* tmpdirScoped()).path
      const database = yield* Layer.build(Database.layer())
      const llm = yield* Layer.build(TestLLM.layer({ fallback: TestLLM.text("Done", "done") }))
      const spawns: ChildProcess.Command[] = []
      const PROVIDER_ID = Provider.ID.make("acp-inst-removal")
      const MODEL_ID = Model.ID.make("acp-inst-removal-model")
      const prompts: Array<{ sessionId: string; text: string }> = []
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Instructions Removal ACP",
        providerID: PROVIDER_ID,
        command: ["unused"],
        loadTools: async () => antigravityTools,
        resolve: () => ({}),
        connect: async (_command, _cwd, client, _signal, resume) => {
          const sessionId = resume?.sessionId ?? "acp_inst_removal_1"
          return {
            sessionId,
            mcpServers: [],
            image: false,
            closed: new Promise<void>(() => {}),
            prompt: async (blocks, written) => {
              written?.()
              const text = blocks.map((block) => (block.type === "text" ? block.text : `[${block.type}]`)).join("\n")
              prompts.push({ sessionId, text })
              await client.sessionUpdate({
                sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  content: { type: "text", text: `ok-${prompts.length}` },
                },
              })
              return { stopReason: "end_turn" }
            },
            cancel: async () => {},
            close: async () => {},
          }
        },
      }
      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const runtime = yield* Layer.buildWithScope(
        AppNodeBuilder.build(
          LayerNode.group([
            Bus.node,
            EnvSecret.node,
            PersistentPty.node,
            Shell.daemonNode,
            Session.node,
            SessionExecution.node,
            SessionInbox.node,
            InstructionEntry.node,
            LocationServiceMap.node,
          ]),
          [
            Global.node.replace(global),
            Database.node.replace(Layer.succeedContext(database)),
            LayerNodePlatform.aiClient.replace(Layer.succeedContext(Context.pick(AI.Service)(llm))),
            PersistentPty.node.replace(PersistentPty.configured(daemon.options)),
            Environment.node.replace(recordingEnvironmentLayer(spawns)),
            Watcher.node.replace(Watcher.configured({ enabled: false })),
            AcpBackend.node.replace(AcpBackend.layer([backend])),
            offlineModels,
          ],
        ),
        scope,
      )
      const sessions = Context.get(runtime, Session.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "ACP instructions removal",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        permissions: [{ action: "skill", resource: "*", effect: "deny" }],
      })
      const services = Context.get(runtime, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: PROVIDER_ID, name: "Instructions Removal ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          }),
        ),
      ).pipe(Effect.provide(services), Scope.provide(scope))

      // Turn 1: add an API instruction entry.
      yield* InstructionEntry.Service.use((entries) =>
        entries.put({ sessionID: session.id, key: InstructionEntry.Key.make("only-rule"), value: "ONLY_RULE_V1" }),
      ).pipe(Effect.provide(runtime))
      yield* sessions.prompt({ sessionID: session.id, text: "t1" })
      yield* sessions.wait(session.id)
      expect(prompts[0].text).toContain("ONLY_RULE_V1")

      // Turn 2: remove it -> PROJECT_INSTRUCTIONS_REMOVED is sent once on the live peer.
      yield* InstructionEntry.Service.use((entries) =>
        entries.remove({ sessionID: session.id, key: InstructionEntry.Key.make("only-rule") }),
      ).pipe(Effect.provide(runtime))
      yield* sessions.prompt({ sessionID: session.id, text: "t2" })
      yield* sessions.wait(session.id)
      expect(prompts[1].sessionId).toBe(prompts[0].sessionId)
      expect(prompts[1].text).toContain(PROJECT_INSTRUCTIONS_REMOVED)

      // Turn 3: staying empty does not resend PROJECT_INSTRUCTIONS_REMOVED.
      yield* sessions.prompt({ sessionID: session.id, text: "t3" })
      yield* sessions.wait(session.id)
      expect(prompts[2].sessionId).toBe(prompts[0].sessionId)
      expect(prompts[2].text).not.toContain(PROJECT_INSTRUCTIONS_REMOVED)

      // Turn 4: re-adding an instruction on the live peer pushes it cleanly.
      yield* InstructionEntry.Service.use((entries) =>
        entries.put({ sessionID: session.id, key: InstructionEntry.Key.make("only-rule"), value: "ONLY_RULE_V2" }),
      ).pipe(Effect.provide(runtime))
      yield* sessions.prompt({ sessionID: session.id, text: "t4" })
      yield* sessions.wait(session.id)
      expect(prompts[3].sessionId).toBe(prompts[0].sessionId)
      expect(prompts[3].text).toContain("ONLY_RULE_V2")
    }),
  )

  liveIt.live("handles cold resume from legacy checkpoint without instructionsHash across update, removal, re-add, and bare slash commands", () =>
    Effect.gen(function* () {
      const daemon = yield* fakeDaemon()
      const root = (yield* tmpdirScoped()).path
      const data = path.join(root, "data")
      const global = Global.layerWith({
        data,
        cache: path.join(root, "cache"),
        config: path.join(root, "config"),
        state: path.join(root, "state"),
        tmp: path.join(root, "tmp"),
        bin: path.join(root, "cache", "bin"),
        log: path.join(data, "log"),
        repos: path.join(data, "repos"),
      })
      const project = (yield* tmpdirScoped()).path
      const database = yield* Layer.build(Database.layer())
      const db = Context.get(database, Database.Service).db
      const llm = yield* Layer.build(TestLLM.layer({ fallback: TestLLM.text("Done", "done") }))
      const spawns: ChildProcess.Command[] = []
      const PROVIDER_ID = Provider.ID.make("acp-legacy-ckpt")
      const MODEL_ID = Model.ID.make("acp-legacy-ckpt-model")
      const prompts: Array<{ sessionId: string; text: string }> = []

      const makeBackend = (): AcpBackend.Descriptor => ({
        id: PROVIDER_ID,
        name: "Legacy Checkpoint ACP",
        providerID: PROVIDER_ID,
        command: ["unused"],
        loadTools: async () => antigravityTools,
        resolve: () => ({}),
        connect: async (_command, _cwd, client, _signal, resume) => {
          const sessionId = resume?.sessionId ?? "acp_legacy_ckpt_1"
          await client.sessionUpdate({
            sessionId,
            update: {
              sessionUpdate: "available_commands_update",
              availableCommands: [{ name: "status", description: "Show status" }],
            },
          })
          return {
            sessionId,
            mcpServers: [],
            image: false,
            closed: new Promise<void>(() => {}),
            prompt: async (blocks, written) => {
              written?.()
              const text = blocks.map((block) => (block.type === "text" ? block.text : `[${block.type}]`)).join("\n")
              prompts.push({ sessionId, text })
              await client.sessionUpdate({
                sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  content: { type: "text", text: `ok-${prompts.length}` },
                },
              })
              return { stopReason: "end_turn" }
            },
            cancel: async () => {},
            close: async () => {},
          }
        },
      })

      const buildRuntime = (scope: Scope.Closeable) =>
        Layer.buildWithScope(
          AppNodeBuilder.build(
            LayerNode.group([
              Bus.node,
              PersistentPty.node,
              Shell.daemonNode,
              Session.node,
              SessionExecution.node,
              SessionInbox.node,
              InstructionEntry.node,
              LocationServiceMap.node,
            ]),
            [
              Global.node.replace(global),
              Database.node.replace(Layer.succeedContext(database)),
              LayerNodePlatform.aiClient.replace(Layer.succeedContext(Context.pick(AI.Service)(llm))),
              PersistentPty.node.replace(PersistentPty.configured(daemon.options)),
              Environment.node.replace(recordingEnvironmentLayer(spawns)),
              Watcher.node.replace(Watcher.configured({ enabled: false })),
              AcpBackend.node.replace(AcpBackend.layer([makeBackend()])),
              offlineModels,
            ],
          ),
          scope,
        )

      const isRecord = (value: unknown): value is Record<string, unknown> =>
        typeof value === "object" && value !== null && !Array.isArray(value)
      const acpCheckpoint = (data: unknown): Record<string, unknown> | undefined => {
        if (!isRecord(data) || !isRecord(data.native)) return undefined
        return isRecord(data.native.acp) ? data.native.acp : undefined
      }
      const stripLatestInstructionsHash = (sessionID: Session.ID) =>
        Effect.gen(function* () {
          const rows = yield* db
            .select()
            .from(SessionMessageTable)
            .where(eq(SessionMessageTable.session_id, sessionID))
            .all()
            .pipe(Effect.orDie)
          const latest = [...rows].reverse().find((row) => {
            const acp = acpCheckpoint(row.data)
            return acp !== undefined && "instructionsHash" in acp
          })
          if (!latest) return
          const parsed = structuredClone(latest.data)
          const acp = acpCheckpoint(parsed)
          if (!acp) return
          delete acp.instructionsHash
          yield* db
            .update(SessionMessageTable)
            .set({ data: parsed })
            .where(eq(SessionMessageTable.id, latest.id))
            .run()
            .pipe(Effect.orDie)
        })

      // Runtime 1: initial turn creates checkpoint, then we strip instructionsHash to simulate a legacy checkpoint.
      const scope1 = yield* Scope.make()
      const session = yield* Effect.gen(function* () {
        const runtime1 = yield* buildRuntime(scope1)
        const sessions1 = Context.get(runtime1, Session.Service)
        const created = yield* sessions1.create({
          location: { directory: AbsolutePath.make(project) },
          title: "ACP legacy checkpoint",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
          permissions: [{ action: "skill", resource: "*", effect: "deny" }],
        })
        const services1 = Context.get(runtime1, LocationServiceMap.Service).get(created.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services1))
        yield* Provider.Service.use((providers) =>
          providers.transform((editor) =>
            editor.add({
              info: { id: PROVIDER_ID, name: "Legacy Checkpoint ACP", activation: "enabled", package: "" },
              models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
            }),
          ),
        ).pipe(Effect.provide(services1), Scope.provide(scope1))

        yield* InstructionEntry.Service.use((entries) =>
          entries.put({ sessionID: created.id, key: InstructionEntry.Key.make("legacy-rule"), value: "LEGACY_RULE_V1" }),
        ).pipe(Effect.provide(runtime1))
        yield* sessions1.prompt({ sessionID: created.id, text: "initial" })
        yield* sessions1.wait(created.id)
        expect(prompts[0].text).toContain("LEGACY_RULE_V1")
        return created
      }).pipe(Effect.ensuring(Scope.close(scope1, Exit.void)))

      // Strip instructionsHash from persisted checkpoint and update rule before cold resume.
      yield* stripLatestInstructionsHash(session.id)

      // Runtime 2 (cold resume): bare slash command must not mark unsent updated rule as sent;
      // following ordinary turn must send updated rule and then deduplicate.
      const scope2 = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope2, Exit.void))
      const runtime2 = yield* buildRuntime(scope2)
      const sessions2 = Context.get(runtime2, Session.Service)
      const services2 = Context.get(runtime2, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services2))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: PROVIDER_ID, name: "Legacy Checkpoint ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          }),
        ),
      ).pipe(Effect.provide(services2), Scope.provide(scope2))

      yield* InstructionEntry.Service.use((entries) =>
        entries.put({ sessionID: session.id, key: InstructionEntry.Key.make("legacy-rule"), value: "LEGACY_RULE_V2" }),
      ).pipe(Effect.provide(runtime2))

      yield* sessions2.prompt({ sessionID: session.id, text: "/status" })
      yield* sessions2.wait(session.id)
      expect(prompts[1].sessionId).toBe("acp_legacy_ckpt_1")
      expect(prompts[1].text).toBe("/status")

      yield* sessions2.prompt({ sessionID: session.id, text: "after slash" })
      yield* sessions2.wait(session.id)
      expect(prompts[2].sessionId).toBe("acp_legacy_ckpt_1")
      expect(prompts[2].text).toContain("LEGACY_RULE_V2")

      yield* sessions2.prompt({ sessionID: session.id, text: "unchanged" })
      yield* sessions2.wait(session.id)
      expect(prompts[3].sessionId).toBe("acp_legacy_ckpt_1")
      expect(prompts[3].text).not.toContain("LEGACY_RULE_V2")

      // Simulate another legacy checkpoint where all instructions were removed before resume.
      yield* stripLatestInstructionsHash(session.id)
      yield* InstructionEntry.Service.use((entries) =>
        entries.remove({ sessionID: session.id, key: InstructionEntry.Key.make("legacy-rule") }),
      ).pipe(Effect.provide(runtime2))

      yield* sessions2.prompt({ sessionID: session.id, text: "removed on legacy resume" })
      yield* sessions2.wait(session.id)
      expect(prompts[4].sessionId).toBe("acp_legacy_ckpt_1")
      expect(prompts[4].text).toContain(PROJECT_INSTRUCTIONS_REMOVED)

      yield* sessions2.prompt({ sessionID: session.id, text: "still empty" })
      yield* sessions2.wait(session.id)
      expect(prompts[5].text).not.toContain(PROJECT_INSTRUCTIONS_REMOVED)

      yield* InstructionEntry.Service.use((entries) =>
        entries.put({ sessionID: session.id, key: InstructionEntry.Key.make("legacy-rule"), value: "LEGACY_RULE_V3" }),
      ).pipe(Effect.provide(runtime2))
      yield* sessions2.prompt({ sessionID: session.id, text: "re-added" })
      yield* sessions2.wait(session.id)
      expect(prompts[6].text).toContain("LEGACY_RULE_V3")
    }),
  )
})
