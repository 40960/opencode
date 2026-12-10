import { describe, expect } from "bun:test"
import { AppNodeBuilder } from "@opencode/core/effect/app-node-builder"
import { Location } from "@opencode/core/location"
import { AbsolutePath } from "@opencode/core/schema"
import { Tool } from "@opencode/core/tool"
import { Flag } from "@opencode/core/flag"
import { Agent } from "@opencode/core/agent"
import { Session } from "@opencode/core/session"
import { SessionMessage } from "@opencode/core/session/message"
import { CodeModeJob } from "@opencode/core/codemode/job"
import { Bus } from "@opencode/core/bus"
import { SessionEvent } from "@opencode/core/session/event"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { Effect, Layer, Schema, Stream } from "effect"
import { AcpToolBridge } from "../src/session/acp/bridge.js"
import { PermissionPolicy } from "../src/permission/policy.js"
import { it } from "./lib/effect"

const toolNode = AppNodeBuilder.build(LayerNode.group([Tool.node, Bus.node]), [
  Location.node.replace(Location.boundNode({ directory: AbsolutePath.make("/project") })),
]).pipe(Layer.provide(Layer.succeed(Flag.Overrides, "full_codemode")))

describe("ACP bridge real tool snapshot", () => {
  it.live("runs Code Mode in the foreground and respects the policy", () =>
    Effect.gen(function* () {
      const tools = yield* Tool.Service
      const calls: string[] = []
      const durable: string[] = []
      const bus = yield* Bus.Service
      yield* bus.subscribe([SessionEvent.Tool.Durable]).pipe(
        Stream.runForEach((event) => Effect.sync(() => durable.push(event.data.id))),
        Effect.forkScoped({ startImmediately: true }),
      )
      yield* tools.transform((editor) => {
        editor.add({
          name: "fixture_echo",
          description: "Fixture",
          input: Schema.Struct({ text: Schema.String }),
          output: Schema.String,
          execute: ({ text }, context) => {
            calls.push(context.id)
            return Effect.succeed({ output: text })
          },
        })
      })
      const selection = yield* AcpToolBridge.select(tools)
      if (!selection) throw new Error("Expected bridge")
      const execute = (name: string, input: Record<string, unknown>, selected = selection) =>
        selected.snapshot
          .execute({
            sessionID: Session.ID.make("ses_bridge_snapshot"),
            agent: Agent.ID.make("build"),
            messageID: SessionMessage.ID.create(),
            call: { type: "tool-call", id: "approved-row", name, input },
            definitions: selected.byName,
          })
          .pipe(Effect.provideService(CodeModeJob.Current, () => Effect.die("must remain foreground")))
      const result = yield* execute("execute", { code: 'return await tools.fixture_echo({text: "ok"})' })
      expect(JSON.stringify(result.content)).toContain("ok")
      expect(calls).toHaveLength(1)
      expect(durable).toEqual([])

      const denied = yield* AcpToolBridge.select(
        tools,
        PermissionPolicy.fromRules([{ action: "fixture_echo", resource: "*", effect: "deny" }]),
      )
      if (!denied) throw new Error("Expected bridge")
      const refused = yield* execute("execute", { code: 'return await tools.fixture_echo({text: "no"})' }, denied)
      expect(JSON.stringify(refused.content)).not.toContain('"no"')
      expect(calls).toHaveLength(1)

      const direct = yield* AcpToolBridge.select(
        tools,
        PermissionPolicy.fromRules([{ action: "execute", resource: "*", effect: "deny" }]),
      )
      if (!direct) throw new Error("Expected bridge")
      expect(direct.byName.has("execute")).toBe(false)
      const directResult = yield* execute("fixture_echo", { text: "direct" }, direct)
      expect(JSON.stringify(directResult.content)).toContain("direct")
    }).pipe(Effect.scoped, Effect.provide(toolNode)),
  )
})
