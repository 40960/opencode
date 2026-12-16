import { Schema } from "effect"

// Display data only. In particular, tool IDs are local to the replay, never message IDs.
export const AcpHistoryEntry = Schema.Union([
  Schema.Struct({
    type: Schema.Literals(["user", "assistant", "thought"]),
    text: Schema.String,
  }),
  Schema.Struct({
    type: Schema.Literal("tool_call"),
    toolCallId: Schema.NonEmptyString,
    title: Schema.String,
    status: Schema.optionalKey(Schema.Literals(["pending", "in_progress", "completed", "failed"])),
  }),
]).annotate({ identifier: "AcpHistoryEntry" })
export type AcpHistoryEntry = typeof AcpHistoryEntry.Type

export const AcpHistorySnapshot = Schema.Struct({
  version: Schema.Literal(1),
  entries: Schema.Array(AcpHistoryEntry),
}).annotate({ identifier: "AcpHistorySnapshot" })
export type AcpHistorySnapshot = typeof AcpHistorySnapshot.Type

export const AcpHistory = Schema.Struct({
  supported: Schema.NullOr(Schema.Boolean),
  snapshot: Schema.NullOr(AcpHistorySnapshot),
  syncedAt: Schema.optionalKey(Schema.Number),
}).annotate({ identifier: "AcpHistory" })
export type AcpHistory = typeof AcpHistory.Type
