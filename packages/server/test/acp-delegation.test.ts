import { expect } from "bun:test"
import { unlink } from "node:fs/promises"
import path from "node:path"
import { Context, Effect, Fiber, Layer, Schedule, Schema } from "effect"
import { Flag } from "@opencode/core/flag"
import { antigravityTools } from "@opencode/core/plugin/provider/antigravity/tools"
import { AcpBackend } from "@opencode/core/session/acp/backend"
import { SessionRestart } from "@opencode/core/session/execution/restart"
import type { Permission } from "@opencode/schema/permission"
import { Provider } from "@opencode/schema/provider"
import { Session } from "@opencode/schema/session"
import type { SessionMessage } from "@opencode/schema/session-message"
import { tmpdirScoped } from "../../core/test/fixture/tmpdir"
import { it } from "../../core/test/lib/effect"
import { connect } from "../../core/src/session/acp/connection"
import { unmappedTools } from "../../core/src/session/acp/tool"
import { serveRoutes } from "./fixture/routes"

const fixtureBackend = (id: string, providerID: string): AcpBackend.Descriptor => ({
  id,
  name: id,
  providerID: Provider.ID.make(providerID),
  command: [process.execPath, path.join(import.meta.dir, "fixture", "acp-delegation-agent.ts"), id],
  connect,
  loadTools: async () => (id === "fictional-editor" ? antigravityTools : unmappedTools),
  resolve: () => ({}),
})
const backend = fixtureBackend("fictional-editor", "fixture-editor")
const alternateBackend = fixtureBackend("fictional-terminal", "fixture-terminal")

const editorModel = { providerID: backend.providerID, id: "editor-model" }
const terminalModel = { providerID: alternateBackend.providerID, id: "terminal-model" }
const reviewerModel = { providerID: "document-worker", id: "annotator" }
const auditorModel = { providerID: "audit-worker", id: "inspector" }
const delegationTools = ["delegate", "follow_up", "delegation_profiles", "delegation_result"]
const ordinaryTool = { name: "fixture_echo", arguments: {} }

const Run = Schema.Struct({ sessionID: Session.ID, roundID: Schema.String, status: Schema.String })
const decodeRun = Schema.decodeUnknownSync(Run)

type Action = {
  name: string
  arguments: Record<string, unknown>
  bridgePermission?: "current" | "foreign" | "unlisted"
}
type Output = {
  setup: string
  sessionId: string
  backendID: string
  registered: boolean
  bridgeName?: string
  runtime?: string
  tools: string[]
  error?: string
  results: { isError?: boolean; content: { text: string }[]; structuredContent?: Record<string, unknown> }[]
}

it.live(
  "delegates across ACP and native providers over one HTTP bridge and preserves child and round IDs on restart",
  () =>
    Effect.gen(function* () {
      const directory = (yield* tmpdirScoped()).path
      const firstTask = Promise.withResolvers<void>()
      const workerEntered = Promise.withResolvers<void>()
      const recoverTask = Promise.withResolvers<void>()
      const nativeRequests: { pathname: string; model: string; task?: string }[] = []
      const native = yield* Effect.acquireRelease(
        Effect.sync(() =>
          Bun.serve({
            hostname: "127.0.0.1",
            port: 0,
            async fetch(request) {
              const body = await request.json()
              const pathname = new URL(request.url).pathname
              const prompt = JSON.stringify(body.messages)
              const task = (
                ["RECOVERY_FOLLOW_UP", "RECOVER_TASK", "SECOND_TASK", "FAIL_TASK", "FIRST_TASK"] as const
              ).find((item) => prompt.includes(item))
              nativeRequests.push({ pathname, model: body.model, task })
              const expected = task === "RECOVER_TASK" || task === "RECOVERY_FOLLOW_UP" ? auditorModel : reviewerModel
              if (pathname !== `/${expected.providerID}/chat/completions` || body.model !== expected.id) {
                return Response.json({ error: { message: "Wrong fixture provider or model" } }, { status: 400 })
              }
              if (task === "FAIL_TASK")
                return Response.json({ error: { message: "Fixture worker refused request" } }, { status: 400 })
              if (task === "RECOVER_TASK") {
                workerEntered.resolve()
                await recoverTask.promise
              }
              if (task === "FIRST_TASK") await firstTask.promise
              const text = {
                RECOVERY_FOLLOW_UP: "RECOVERY_FOLLOW_UP_RESULT",
                RECOVER_TASK: "RECOVERED_RESULT",
                SECOND_TASK: "SECOND_RESULT",
                FIRST_TASK: "FIRST_RESULT",
              }[task ?? "FIRST_TASK"]
              const response = {
                id: "answer",
                object: "chat.completion.chunk",
                created: 1,
                model: body.model,
                choices: [{ index: 0, delta: { role: "assistant", content: text }, finish_reason: "stop" }],
              }
              return new Response(`data: ${JSON.stringify(response)}\n\ndata: [DONE]\n\n`, {
                headers: { "content-type": "text/event-stream" },
              })
            },
          }),
        ),
        (server) =>
          Effect.promise(() => {
            firstTask.resolve()
            recoverTask.resolve()
            return server.stop(true)
          }),
      )
      const plugin = path.join(directory, "fixture-plugin")
      yield* Effect.promise(async () => {
        await Bun.write(
          path.join(plugin, "package.json"),
          JSON.stringify({ name: "fixture-bridge-tools", type: "module", exports: "./index.js" }),
        )
        await Bun.write(
          path.join(plugin, "index.js"),
          `export default {
          id: "fixture-bridge-tools",
          async setup(ctx) {
            await ctx.tool.transform((editor) => editor.add({
              name: "fixture_echo",
              description: "An ordinary plugin tool on the ACP bridge",
              input: { type: "object", properties: {}, additionalProperties: false },
              options: { codemode: false },
              execute: async () => ({ content: [{ type: "text", text: "echo from the plugin" }] }),
            }))
          },
        }`,
        )
      })
      const configure = (experimental: {
        acp_delegation?: boolean
        subagent_depth?: number
        full_codemode?: boolean
      }) =>
        Effect.promise(() =>
          Bun.write(
            path.join(directory, "opencode.json"),
            JSON.stringify({
              experimental,
              plugins: [{ package: plugin }],
              providers: {
                [editorModel.providerID]: { package: "", models: { [editorModel.id]: {} } },
                [terminalModel.providerID]: { package: "", models: { [terminalModel.id]: {} } },
                ...Object.fromEntries(
                  [reviewerModel, auditorModel].map(({ providerID, id }) => [
                    providerID,
                    {
                      package: "aisdk:@ai-sdk/openai-compatible",
                      settings: { apiKey: "fixture", baseURL: new URL(providerID, native.url).href },
                      models: { [id]: {} },
                    },
                  ]),
                ),
              },
              agents: {
                reviewer: { mode: "subagent", model: `${reviewerModel.providerID}/${reviewerModel.id}` },
                auditor: { mode: "subagent", model: `${auditorModel.providerID}/${auditorModel.id}` },
                forbidden: { mode: "subagent", model: `${reviewerModel.providerID}/${reviewerModel.id}` },
              },
            }),
          ),
        )
      yield* configure({ acp_delegation: true, full_codemode: true })

      const start = Effect.gen(function* () {
        const server = yield* serveRoutes(
          {
            database: { path: path.join(directory, "test.db") },
            config: { directory, claude: false },
            fs: { filewatcher: false },
            models: { fetch: false },
          },
          [
            AcpBackend.node.replace(AcpBackend.layer([backend, alternateBackend])),
            // The developer's OPENCODE_FLAGS must not override the config under test.
            Flag.node.replace(Flag.node.mapLayer(Layer.provide(Layer.succeed(Flag.Overrides, undefined)))),
          ],
        )
        yield* server.pluginsLoaded(directory)

        const call = <T = unknown>(route: string, payload?: object) =>
          Effect.promise(async () => {
            const url = new URL(route, "http://opencode.local")
            url.searchParams.set("location[directory]", directory)
            const response = await server.fetch(
              url,
              payload === undefined
                ? undefined
                : {
                    method: "POST",
                    headers: { "content-type": "application/json" },
                    body: JSON.stringify(payload),
                  },
            )
            if (!response.ok) throw new Error(`${route} returned ${response.status}: ${await response.text()}`)
            if (response.status === 204) return undefined as T
            const result = await response.json()
            return ("data" in result ? result.data : result) as T
          })

        const wait = (id: string) => call(`/api/experimental/session/${id}/wait`, {})
        const submit = (id: string, actions: readonly Action[]) =>
          call(`/api/session/${id}/prompt`, { text: `fixture-tools:${JSON.stringify(actions)}` })
        const ask = Effect.fnUntraced(function* (id: string, actions: readonly Action[]) {
          yield* submit(id, actions)
          yield* wait(id)
          const messages = yield* call<SessionMessage.Info[]>(`/api/session/${id}/message?order=asc&limit=100`)
          const answer = messages.findLast((message) => message.type === "assistant")
          if (answer?.type !== "assistant") throw new Error("No ACP reply")
          const text = answer.content.flatMap((part) => (part.type === "text" ? [part.text] : [])).join("")
          if (!text) throw new Error(`No ACP text: ${JSON.stringify(answer)}`)
          const output = JSON.parse(text) as Output
          if (output.error) throw new Error(output.error)
          return output
        })

        return {
          ask,
          call,
          submit,
          wait,
          recover: Context.get(server.context, SessionRestart.Service).resumeSuspendedSessions,
        }
      })

      const interrupted = yield* Effect.scoped(
        Effect.gen(function* () {
          const { ask, call } = yield* start
          const parent = yield* call<Session.Info>("/api/session", {
            title: "In-flight recovery",
            location: { directory },
            model: terminalModel,
          })
          const response = yield* ask(parent.id, [
            {
              name: "delegate",
              arguments: { agent: "auditor", description: "Restart the service", prompt: "RECOVER_TASK" },
            },
            { name: "delegation_result", arguments: { waitSeconds: 0.05 } },
          ])
          expect(response).toMatchObject({ backendID: alternateBackend.id, setup: "session/new", registered: true })
          const run = decodeRun(response.results[0]?.structuredContent)
          expect(response.results[1]?.structuredContent).toMatchObject({ ...run, status: "pending" })
          yield* Effect.promise(() => workerEntered.promise).pipe(Effect.timeout("10 seconds"))
          return { parent, run, sessionId: response.sessionId, attempts: nativeRequests.length }
        }),
      )
      recoverTask.resolve()
      yield* Effect.scoped(
        Effect.gen(function* () {
          const { ask, call, recover } = yield* start
          const readRound = (waitSeconds = 0) =>
            ask(interrupted.parent.id, [
              {
                name: "delegation_result",
                arguments: { sessionID: interrupted.run.sessionID, roundID: interrupted.run.roundID, waitSeconds },
              },
            ])
          const beforeRecovery = yield* readRound()
          expect(beforeRecovery).toMatchObject({
            backendID: alternateBackend.id,
            setup: "session/resume",
            sessionId: interrupted.sessionId,
          })
          expect(beforeRecovery.results[0]?.structuredContent).toMatchObject({ ...interrupted.run, status: "pending" })
          const followUp = {
            name: "follow_up",
            arguments: { sessionID: interrupted.run.sessionID, prompt: "RECOVERY_FOLLOW_UP" },
          }
          const premature = yield* ask(interrupted.parent.id, [followUp])
          expect(premature.results[0]).toMatchObject({
            isError: true,
            content: [{ text: expect.stringContaining("work round awaiting recovery") }],
          })
          expect(nativeRequests).toHaveLength(interrupted.attempts)
          expect((yield* readRound()).results[0]?.structuredContent).toMatchObject({
            ...interrupted.run,
            status: "pending",
          })
          yield* recover
          const response = yield* readRound(4)
          expect(response.results[0]?.structuredContent).toEqual({
            sessionID: interrupted.run.sessionID,
            roundID: interrupted.run.roundID,
            status: "completed",
            report: expect.stringContaining("RECOVERED_RESULT"),
          })
          const children = yield* call<Session.Info[]>(`/api/session?parentID=${interrupted.parent.id}`)
          expect(children.map((child) => child.id)).toEqual([interrupted.run.sessionID])
          expect(children[0]).toMatchObject({ agent: "auditor", model: auditorModel })
          expect(nativeRequests.slice(interrupted.attempts)).toContainEqual({
            pathname: `/${auditorModel.providerID}/chat/completions`,
            model: auditorModel.id,
            task: "RECOVER_TASK",
          })
          const continued = yield* ask(interrupted.parent.id, [
            followUp,
            { name: "delegation_result", arguments: { waitSeconds: 4 } },
          ])
          const newRound = decodeRun(continued.results[0]?.structuredContent)
          expect(newRound.sessionID).toBe(interrupted.run.sessionID)
          expect(newRound.roundID).not.toBe(interrupted.run.roundID)
          expect(continued.results[1]?.structuredContent).toMatchObject({
            ...newRound,
            status: "completed",
            report: expect.stringContaining("RECOVERY_FOLLOW_UP_RESULT"),
          })
          expect(nativeRequests.filter((request) => request.task === "RECOVERY_FOLLOW_UP")).toHaveLength(1)
          expect((yield* readRound()).results[0]?.structuredContent).toEqual(response.results[0]?.structuredContent)
        }),
      )

      const first = yield* Effect.scoped(
        Effect.gen(function* () {
          const { ask, call, submit, wait, recover } = yield* start
          yield* Effect.addFinalizer(() => Effect.sync(() => firstTask.resolve()))
          const parent = yield* call<Session.Info>("/api/session", {
            title: "Delegation parent",
            location: { directory },
            model: editorModel,
            permissions: [{ action: "subagent", resource: "forbidden", effect: "deny" }],
          })
          const foreign = yield* call<Session.Info>("/api/session", {
            title: "Different parent",
            location: { directory },
          })
          const foreignChild = yield* call<Session.Info>("/api/session", {
            title: "Foreign child",
            parentID: foreign.id,
            agent: "reviewer",
          })
          const { backendID, setup, registered, tools, results, sessionId } = yield* ask(parent.id, [
            {
              name: "delegate",
              arguments: { agent: "forbidden", description: "Denied worker", prompt: "Must not run" },
            },
            { name: "follow_up", arguments: { sessionID: foreignChild.id, prompt: "Must not run" } },
            {
              name: "delegate",
              arguments: { agent: "reviewer", description: "Review fixture", prompt: "FIRST_TASK" },
              bridgePermission: "current",
            },
            { name: "delegation_result", arguments: { waitSeconds: 0.05 } },
            {
              name: "delegation_result",
              arguments: { sessionID: interrupted.run.sessionID, roundID: interrupted.run.roundID },
            },
            { name: "delegation_profiles", arguments: {} },
            ordinaryTool,
            { name: "delegation_profiles", arguments: {}, bridgePermission: "foreign" },
            { name: "delegation_profiles", arguments: {}, bridgePermission: "unlisted" },
          ])
          expect(backendID).toBe(backend.id)
          expect(setup).toBe("session/new")
          expect(registered).toBe(true)
          expect(tools).toEqual(expect.arrayContaining([...delegationTools, ordinaryTool.name, "execute"]))
          expect(tools).not.toContain("subagent")
          expect(results.slice(7)).toEqual([
            { isError: true, content: [{ text: "ACP bridge permission denied" }] },
            { isError: true, content: [{ text: "ACP bridge permission denied" }] },
          ])
          expect(results[0]).toMatchObject({ isError: true, content: [{ text: expect.stringContaining("denied") }] })
          expect(results[1]).toMatchObject({
            isError: true,
            content: [{ text: expect.stringContaining("not a direct child") }],
          })
          const run = decodeRun(results[2]?.structuredContent)
          expect(results[4]).toMatchObject({
            isError: true,
            content: [{ text: expect.stringContaining("not a direct child") }],
          })
          expect(results[3]?.structuredContent).toMatchObject({
            sessionID: run.sessionID,
            roundID: run.roundID,
            status: "pending",
          })
          expect(results[5]?.structuredContent).toMatchObject({
            profiles: expect.arrayContaining([
              expect.objectContaining({ id: "reviewer", model: reviewerModel }),
              expect.objectContaining({ id: "auditor", model: auditorModel }),
            ]),
          })
          expect(results[6]).toMatchObject({ content: [{ text: "echo from the plugin" }] })
          const busy = yield* ask(parent.id, [
            { name: "follow_up", arguments: { sessionID: run.sessionID, prompt: "BUSY_TASK" } },
          ])
          expect(decodeRun(busy.results[0]?.structuredContent)).toEqual(run)
          firstTask.resolve()
          yield* wait(run.sessionID)
          const childMessages = yield* call<SessionMessage.Info[]>(`/api/session/${run.sessionID}/message`)
          expect(childMessages).toContainEqual(expect.objectContaining({ type: "user", text: "BUSY_TASK" }))
          const child = yield* call<Session.Info>(`/api/session/${run.sessionID}`)
          expect(child).toMatchObject({
            parentID: parent.id,
            agent: "reviewer",
            model: reviewerModel,
          })
          expect(nativeRequests).toContainEqual({
            pathname: `/${reviewerModel.providerID}/chat/completions`,
            model: reviewerModel.id,
            task: "FIRST_TASK",
          })
          const noPrompt = yield* call<SessionMessage.Info[]>(`/api/session/${foreignChild.id}/message`)
          expect(noPrompt).toEqual([])
          const sessions = yield* call<Session.Info[]>(`/api/session?parentID=${parent.id}`)
          expect(sessions.map((item) => item.id)).toEqual([run.sessionID])

          const controlled = yield* call<Session.Info>("/api/session", {
            title: "Approval must not outlive the prompt",
            location: { directory },
            model: editorModel,
            permissions: [{ action: "subagent", resource: "reviewer", effect: "ask" }],
          })
          const unsupported = yield* call<Session.Info>("/api/session", {
            title: "Unsupported backend",
            parentID: controlled.id,
            model: terminalModel,
            agent: "reviewer",
          })
          const rejected = yield* ask(controlled.id, [
            { name: "follow_up", arguments: { sessionID: unsupported.id, prompt: "Must not run on ACP" } },
          ])
          expect(rejected.results[0]).toMatchObject({
            isError: true,
            content: [{ text: expect.stringContaining("child configured to use an ACP backend") }],
          })
          expect(yield* call<SessionMessage.Info[]>(`/api/session/${unsupported.id}/message`)).toEqual([])
          const controlledChildren = () =>
            call<Session.Info[]>(`/api/session?parentID=${controlled.id}`).pipe(
              Effect.map((children) => children.map((child) => child.id)),
            )
          const delegate = {
            name: "delegate",
            arguments: { agent: "reviewer", description: "Approval test", prompt: "FIRST_TASK" },
          }
          const approval = () =>
            call<Permission.Request[]>("/api/permission/request").pipe(
              Effect.map((requests) => requests.find((item) => item.sessionID === controlled.id)),
              Effect.filterOrFail(
                (item) => item !== undefined,
                () => "waiting for the native subagent approval",
              ),
              Effect.retry({ schedule: Schedule.spaced("25 millis") }),
              Effect.timeout("10 seconds"),
            )
          const reply = (request: Permission.Request, decision: Permission.Reply, message?: string) =>
            call(`/api/session/${controlled.id}/permission/${request.id}/reply`, { decision, message })

          yield* submit(controlled.id, [
            delegate,
            { ...delegate, arguments: { ...delegate.arguments, agent: "auditor" } },
          ])
          yield* reply(yield* approval(), "reject")
          yield* wait(controlled.id)
          const messages = yield* call<SessionMessage.Info[]>(
            `/api/session/${controlled.id}/message?order=asc&limit=100`,
          )
          const declined = messages.findLast((message) => message.type === "assistant")
          const messageIDs = messages.map((message) => message.id)
          expect(declined?.content.some((part) => part.type === "text")).toBe(false)
          expect(declined).toMatchObject({
            error: { type: "aborted" },
            content: expect.arrayContaining([
              expect.objectContaining({
                type: "tool",
                name: "subagent",
                state: expect.objectContaining({
                  status: "error",
                  error: { type: "aborted", message: "The user declined this tool call" },
                }),
              }),
            ]),
          })
          expect(yield* controlledChildren()).toEqual([unsupported.id])
          expect(yield* call<Permission.Request[]>("/api/permission/request")).toEqual([])
          yield* recover
          yield* wait(controlled.id)
          const afterRecovery = yield* call<SessionMessage.Info[]>(
            `/api/session/${controlled.id}/message?order=asc&limit=100`,
          )
          expect(afterRecovery.map((message) => message.id)).toEqual(messageIDs)

          const corrected = yield* ask(controlled.id, [delegate, { name: "delegation_profiles", arguments: {} }]).pipe(
            Effect.forkChild,
          )
          const feedback = "Do not delegate this request."
          yield* reply(yield* approval(), "reject", feedback)
          const correctedResults = (yield* Fiber.join(corrected)).results
          expect(correctedResults[0]).toMatchObject({
            isError: true,
            content: [{ text: feedback }],
          })
          expect(correctedResults[1]?.structuredContent).toMatchObject({ profiles: expect.any(Array) })
          const correctedMessages = yield* call<SessionMessage.Info[]>(
            `/api/session/${controlled.id}/message?order=asc&limit=100`,
          )
          expect(correctedMessages.findLast((message) => message.type === "assistant")).toMatchObject({
            content: expect.arrayContaining([
              expect.objectContaining({
                type: "tool",
                name: "subagent",
                state: expect.objectContaining({
                  status: "error",
                  error: { type: "permission.rejected", message: feedback },
                }),
              }),
            ]),
          })
          expect(yield* controlledChildren()).toEqual([unsupported.id])

          yield* call(`/api/session/${controlled.id}/prompt`, { text: `fixture-tools:${JSON.stringify([delegate])}` })
          const request = yield* approval()
          expect(request).toMatchObject({ action: "subagent", resources: ["reviewer"] })
          expect(yield* controlledChildren()).toEqual([unsupported.id])
          expect(yield* call<{ interrupted: boolean }>(`/api/session/${controlled.id}/interrupt`, {})).toEqual({
            interrupted: true,
          })
          yield* wait(controlled.id)
          expect(yield* call<Permission.Request[]>("/api/permission/request")).toEqual([])
          expect(yield* controlledChildren()).toEqual([unsupported.id])

          const approved = yield* ask(controlled.id, [delegate]).pipe(Effect.forkChild)
          const nextRequest = yield* approval()
          expect(nextRequest.id).not.toBe(request.id)
          yield* reply(nextRequest, "once")
          const approvedRun = decodeRun((yield* Fiber.join(approved)).results[0]?.structuredContent)
          yield* wait(approvedRun.sessionID)
          const children = yield* controlledChildren()
          expect(children.sort()).toEqual([unsupported.id, approvedRun.sessionID].sort())
          const beforeModelChange = yield* call<SessionMessage.Info[]>(`/api/session/${approvedRun.sessionID}/message`)
          const modelChanged = yield* ask(controlled.id, [
            { name: "follow_up", arguments: { sessionID: approvedRun.sessionID, prompt: "Must not run on ACP" } },
          ]).pipe(Effect.forkChild)
          const followUpApproval = yield* approval()
          yield* call(`/api/session/${approvedRun.sessionID}/model`, { model: terminalModel })
          yield* reply(followUpApproval, "once")
          expect((yield* Fiber.join(modelChanged)).results[0]).toMatchObject({
            isError: true,
            content: [{ text: expect.stringContaining("ACP backend") }],
          })
          const afterModelChange = yield* call<SessionMessage.Info[]>(`/api/session/${approvedRun.sessionID}/message`)
          expect(afterModelChange.filter((message) => message.type !== "model-switched")).toEqual(
            beforeModelChange.filter((message) => message.type !== "model-switched"),
          )
          return { parent: parent.id, sessionId, run }
        }),
      )

      const second = yield* Effect.scoped(
        Effect.gen(function* () {
          const { ask, wait } = yield* start
          const resumed = yield* ask(first.parent, [
            {
              name: "delegation_result",
              arguments: { sessionID: first.run.sessionID, roundID: first.run.roundID, waitSeconds: 2 },
            },
            { name: "follow_up", arguments: { sessionID: first.run.sessionID, prompt: "SECOND_TASK" } },
          ])
          expect(resumed).toMatchObject({ setup: "session/resume", sessionId: first.sessionId, registered: true })
          expect(resumed.bridgeName).toBeString()
          expect(resumed.runtime).toContain("<opencode_acp_runtime>")
          expect(resumed.runtime).toContain(resumed.bridgeName!)
          expect(resumed.runtime).toContain("delegation_profiles")
          expect(resumed.results[0]?.structuredContent).toMatchObject({
            status: "completed",
            report: expect.stringContaining("FIRST_RESULT"),
          })
          const run = decodeRun(resumed.results[1]?.structuredContent)
          expect(run.sessionID).toBe(first.run.sessionID)
          expect(run.roundID).not.toBe(first.run.roundID)
          yield* wait(run.sessionID)
          expect(nativeRequests).toContainEqual({
            pathname: `/${reviewerModel.providerID}/chat/completions`,
            model: reviewerModel.id,
            task: "SECOND_TASK",
          })
          return run
        }),
      )

      yield* Effect.promise(() => Bun.write(path.join(directory, ".fixture-load"), ""))
      yield* Effect.scoped(
        Effect.gen(function* () {
          const { ask, call, wait } = yield* start
          const loaded = yield* ask(
            first.parent,
            [first.run, second].map(({ sessionID, roundID }) => ({
              name: "delegation_result",
              arguments: { sessionID, roundID, waitSeconds: 2 },
            })),
          )
          expect(loaded).toMatchObject({ setup: "session/load", sessionId: first.sessionId, registered: true })
          expect(loaded.results[0]?.structuredContent?.report).toContain("FIRST_RESULT")
          expect(loaded.results[0]?.structuredContent?.report).not.toContain("SECOND_RESULT")
          expect(loaded.results[1]?.structuredContent?.report).toContain("SECOND_RESULT")

          const failed = yield* ask(first.parent, [
            {
              name: "delegate",
              arguments: { agent: "reviewer", description: "Fail fixture round", prompt: "FAIL_TASK" },
            },
            { name: "delegation_result", arguments: { waitSeconds: 4 } },
          ])
          expect(failed.results[1]?.structuredContent).toMatchObject({
            status: "error",
            report: expect.stringContaining("Fixture worker refused request"),
          })
          const failedRun = decodeRun(failed.results[0]?.structuredContent)
          const wrongRound = yield* ask(first.parent, [
            {
              name: "delegation_result",
              arguments: { sessionID: first.run.sessionID, roundID: failedRun.roundID },
            },
          ])
          expect(wrongRound.results[0]?.structuredContent).toEqual({
            sessionID: first.run.sessionID,
            roundID: failedRun.roundID,
            status: "unavailable",
          })

          yield* call(`/api/session/${first.parent}/compact`, {})
          yield* wait(first.parent)
          const messages = yield* call<SessionMessage.Info[]>(
            `/api/session/${first.parent}/message?order=asc&limit=100`,
          )
          expect(messages.findLast((message) => message.type === "compaction")).toMatchObject({
            type: "compaction",
            status: "completed",
            summary: expect.stringMatching(/^ACP compaction probe: .*"isError":true/),
          })
        }),
      )

      yield* Effect.promise(() => unlink(path.join(directory, `.fixture-${first.sessionId}`)))
      yield* Effect.scoped(
        Effect.gen(function* () {
          const { ask, call } = yield* start
          const response = yield* ask(first.parent, [
            {
              name: "delegation_result",
              arguments: { sessionID: second.sessionID, roundID: second.roundID },
            },
          ])
          expect(response).toMatchObject({ setup: "session/new", registered: true })
          expect(response.sessionId).not.toBe(first.sessionId)
          expect(response.results[0]?.structuredContent?.report).toContain("SECOND_RESULT")
          const children = yield* call<Session.Info[]>(`/api/session?parentID=${first.parent}`)
          expect(children).toHaveLength(2)
          expect(children.find(({ id }) => id === first.run.sessionID)).toBeDefined()
        }),
      )

      for (const experimental of [{}, { acp_delegation: false }, { acp_delegation: true, subagent_depth: 0 }]) {
        yield* configure(experimental)
        yield* Effect.scoped(
          Effect.gen(function* () {
            const { ask, call } = yield* start
            const parent = yield* call<Session.Info>("/api/session", {
              title: "Restricted delegation",
              location: { directory },
              model: editorModel,
            })
            const delegate = {
              name: "delegate",
              arguments: { agent: "reviewer", description: "Must not spawn", prompt: "Must not run" },
            }
            const actions: Action[] = [ordinaryTool]
            if (experimental.acp_delegation) actions.push(delegate)
            const response = yield* ask(parent.id, actions)
            expect(response.registered).toBe(true)
            expect(response.results[0]).toMatchObject({ content: [{ text: "echo from the plugin" }] })
            if (experimental.acp_delegation) {
              expect(response.results[1]).toMatchObject({
                isError: true,
                content: [{ text: expect.stringContaining("depth limit reached (0)") }],
              })
            } else {
              for (const tool of delegationTools) expect(response.tools).not.toContain(tool)
            }
            expect(yield* call<Session.Info[]>(`/api/session?parentID=${parent.id}`)).toEqual([])
          }),
        )
      }
    }),
)
