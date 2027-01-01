export * as Command from "./command.js"

import { Schema } from "effect"
import { ephemeral, inventory } from "./event.js"
import { optional } from "./schema.js"

const Updated = ephemeral({ type: "command.updated", schema: {} })

export interface Info extends Schema.Schema.Type<typeof Info> {}
export const Info = Schema.Struct({
  name: Schema.String,
  description: Schema.String.pipe(optional),
}).annotate({ identifier: "Command.Info" })

const Metadata = Schema.Record(Schema.String, Schema.Unknown)

export interface AdvertisedInput extends Schema.Schema.Type<typeof AdvertisedInput> {}
export const AdvertisedInput = Schema.Struct({
  hint: Schema.String,
  _meta: optional(Metadata),
}).annotate({ identifier: "Command.AdvertisedInput" })

export interface AdvertisedCommand extends Schema.Schema.Type<typeof AdvertisedCommand> {}
export const AdvertisedCommand = Schema.Struct({
  name: Schema.String,
  description: Schema.String,
  input: optional(AdvertisedInput),
  _meta: optional(Metadata),
}).annotate({ identifier: "Command.AdvertisedCommand" })

export const Event = {
  Updated,
  Definitions: inventory(Updated),
}
