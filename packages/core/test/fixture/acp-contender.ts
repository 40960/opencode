// Deliberately runs in another process: no shared JS semaphore or exit fence.
import { Model } from "@opencode/schema/model"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { DateTime, Effect } from "effect"
import { TestConsole } from "effect/testing"
import { Agent } from "../../src/agent.js"
import { Bus } from "../../src/bus.js"
import { Database } from "../../src/database/database.js"
import { AppNodeBuilder } from "../../src/effect/app-node-builder.js"
import { Environment } from "../../src/environment/index.js"
import { FileAccess } from "../../src/file-access.js"
import { KV } from "../../src/kv.js"
import { Location } from "../../src/location.js"
import { Permission } from "../../src/permission.js"
import { antigravityBackend } from "../../src/plugin/provider/antigravity/backend.js"
import { AbsolutePath } from "../../src/schema.js"
import { Session } from "../../src/session.js"
import { AcpBackend } from "../../src/session/acp/backend.js"
import { SessionAcpExternal } from "../../src/session/acp/external.js"
import { SessionAcpTurn } from "../../src/session/acp/turn.js"
import { SessionMessage } from "../../src/session/message.js"
import { SessionStore } from "../../src/session/store.js"
import { ShellSelect } from "../../src/shell/select.js"
import { Snapshot } from "../../src/snapshot.js"

const [file, directory, id] = process.argv.slice(2)
let connects = 0
const backend = {
  ...antigravityBackend,
  flag: undefined,
  resolveAccount: undefined,
  connect: async () => {
    connects++
    throw new Error("Unexpected concurrent writer")
  },
}
const app = AppNodeBuilder.build(
  LayerNode.group([
    Session.node,
    KV.node,
    Database.node,
    Bus.node,
    Location.node,
    Agent.node,
    Environment.node,
    FileAccess.node,
    Permission.node,
    SessionStore.node,
    ShellSelect.node,
    Snapshot.node,
  ]),
  [
    Database.node.replace(Database.configured({ path: file })),
    Location.node.replace(Location.boundNode({ directory: AbsolutePath.make(directory) })),
  ],
)
const result = await Effect.runPromise(
  Effect.gen(function* () {
    const turn = yield* SessionAcpTurn.make
    const detached = yield* SessionAcpExternal.unbind(Session.ID.make(id)).pipe(Effect.flip)
    const opened = yield* SessionAcpExternal.openExternalSession({ backendID: backend.id, sessionId: "native-thread" })
    const failure = yield* turn
      .run({
        backend,
        sessionID: opened.session.id,
        cwd: directory,
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ providerID: backend.providerID, id: Model.ID.make("gemini-4-neon") }),
        prior: [],
        current: [
          {
            type: "user",
            id: SessionMessage.ID.create(),
            time: { created: DateTime.makeUnsafe(1) },
            text: "contender",
          },
        ],
      })
      .pipe(Effect.flip)
    return {
      error: detached.message,
      created: opened.created,
      owner: opened.session.id,
      blocked: failure.message.includes("busy"),
      connects,
    }
  }).pipe(
    Effect.scoped,
    Effect.provide(AcpBackend.layer([backend])),
    Effect.provide(app),
    Effect.provide(TestConsole.layer),
  ),
)
console.log(JSON.stringify(result))
