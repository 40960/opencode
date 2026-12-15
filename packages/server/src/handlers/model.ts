import { Flag } from "@opencode/core/flag"
import { Model } from "@opencode/core/model"
import { AcpBackend } from "@opencode/core/session/acp/backend"
import { Effect, Option } from "effect"
import { HttpApiBuilder } from "effect/http-api"
import { Api } from "../api"
import { response } from "../location"

export const ModelHandler = HttpApiBuilder.group(Api, "server.model", (handlers) =>
  Effect.gen(function* () {
    return handlers
      .handle(
        "model.list",
        Effect.fnUntraced(function* (ctx) {
          const models = yield* Model.Service
          const backends = yield* AcpBackend.Service
          const flags = yield* Flag.Service
          const result = yield* response(models.available(ctx.query.types))
          const acp = new Set((yield* backends.list(Option.some(flags))).map((backend) => backend.providerID))
          // Explicit false distinguishes a disabled route from a legacy server that omits the field.
          return {
            ...result,
            data: result.data.map((model) => (model.package ? model : { ...model, acp: acp.has(model.providerID) })),
          }
        }),
      )
      .handle(
        "model.default",
        Effect.fnUntraced(function* () {
          const models = yield* Model.Service
          return yield* response(models.default())
        }),
      )
  }),
)
