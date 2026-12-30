import { describe, expect, test } from "bun:test"
import type { CreateElicitationRequest, ElicitationSchema } from "@agentclientprotocol/sdk"
import {
  canHandle,
  formFields,
  formRequest,
  isFormRequest,
  responseFor,
} from "../src/session/acp/elicitation.js"

describe("ACP elicitation form mapping", () => {
  test("maps string, number, integer, boolean, enum, titled enum, and multiselect fields", () => {
    const schema: ElicitationSchema = {
      type: "object",
      title: "Fixture form",
      description: "Fixture description",
      required: ["name", "count", "enabled", "colors"],
      properties: {
        name: {
          type: "string",
          title: "Name",
          description: "Your name",
          minLength: 2,
          maxLength: 20,
          pattern: "^[A-Za-z]+$",
          format: "email",
          default: "Ada",
        },
        note: { type: "string" },
        count: { type: "integer", title: "Count", minimum: 1, maximum: 5, default: 2 },
        ratio: { type: "number", minimum: 0.5, maximum: 1.5 },
        enabled: { type: "boolean", default: true },
        choice: {
          type: "string",
          oneOf: [
            { const: "a", title: "Alpha", description: "First" },
            { const: "b", title: "Beta" },
          ],
          default: "b",
        },
        plain: { type: "string", enum: ["x", "y"], default: "x" },
        colors: {
          type: "array",
          title: "Colors",
          items: { anyOf: [{ const: "red", title: "Red" }, { const: "blue", title: "Blue" }] },
          minItems: 1,
          maxItems: 2,
          default: ["red"],
        },
        tags: {
          type: "array",
          items: { type: "string", enum: ["one", "two"] },
        },
      },
    }
    const mapped = formFields(schema)
    expect(mapped.ok).toBe(true)
    if (!mapped.ok) return
    expect(mapped.fields).toEqual([
      expect.objectContaining({
        key: "name",
        type: "string",
        title: "Name",
        description: "Your name",
        required: true,
        minLength: 2,
        maxLength: 20,
        pattern: "^[A-Za-z]+$",
        format: "email",
        default: "Ada",
      }),
      expect.objectContaining({ key: "note", type: "string", title: "note" }),
      expect.objectContaining({
        key: "count",
        type: "integer",
        required: true,
        minimum: 1,
        maximum: 5,
        default: 2,
      }),
      expect.objectContaining({ key: "ratio", type: "number", minimum: 0.5, maximum: 1.5 }),
      expect.objectContaining({ key: "enabled", type: "boolean", required: true, default: true }),
      expect.objectContaining({
        key: "choice",
        type: "string",
        custom: false,
        default: "b",
        options: [
          { value: "a", label: "Alpha", description: "First" },
          { value: "b", label: "Beta" },
        ],
      }),
      expect.objectContaining({
        key: "plain",
        type: "string",
        custom: false,
        default: "x",
        options: [
          { value: "x", label: "x" },
          { value: "y", label: "y" },
        ],
      }),
      expect.objectContaining({
        key: "colors",
        type: "multiselect",
        required: true,
        custom: false,
        minItems: 1,
        maxItems: 2,
        default: ["red"],
      }),
      expect.objectContaining({
        key: "tags",
        type: "multiselect",
        custom: false,
        options: [
          { value: "one", label: "one" },
          { value: "two", label: "two" },
        ],
      }),
    ])
  })

  test("rejects unknown custom property types and builds metadata for form requests", () => {
    const unsupported = formFields({
      type: "object",
      properties: { thing: { type: "future" } as never },
    })
    expect(unsupported).toEqual({ ok: false })
    expect(formFields({ type: "object" })).toEqual({ ok: true, fields: [] })

    const request = {
      mode: "form",
      sessionId: "acp-session",
      toolCallId: "tool-1",
      message: "Please answer",
      requestedSchema: {
        type: "object",
        title: "Schema title",
        description: "Schema description",
        properties: { name: { type: "string" } },
      },
    } as CreateElicitationRequest
    expect(isFormRequest(request)).toBe(true)
    expect(canHandle(request)).toBe(true)
    expect(
      canHandle({
        mode: "url",
        sessionId: "acp-session",
        url: "https://example.com",
        elicitationId: "e1",
        message: "go",
      }),
    ).toBe(false)
    const fields = formFields((request as Extract<CreateElicitationRequest, { mode: "form" }>).requestedSchema)
    if (!fields.ok) return
    const form = formRequest(request as Extract<CreateElicitationRequest, { mode: "form" }>, "ses_1", fields.fields)
    expect(form).toMatchObject({
      sessionID: "ses_1",
      title: "Please answer",
      metadata: {
        kind: "acp-elicitation",
        message: "Please answer",
        schemaTitle: "Schema title",
        schemaDescription: "Schema description",
        toolCallId: "tool-1",
      },
      fields: [expect.objectContaining({ key: "name", type: "string" })],
    })
  })

  test("maps answers to accept content and cancellations to cancel", () => {
    const fields = formFields({
      type: "object",
      properties: {
        name: { type: "string" },
        count: { type: "integer" },
        ok: { type: "boolean" },
        colors: { type: "array", items: { type: "string", enum: ["red", "blue"] } },
      },
    })
    if (!fields.ok) throw new Error("fields")
    expect(
      responseFor(
        {
          status: "answered",
          answer: { name: "Ada", count: 2, ok: true, colors: ["red"], extra: "dropped" as never },
        },
        fields.fields,
      ),
    ).toEqual({ action: "accept", content: { name: "Ada", count: 2, ok: true, colors: ["red"] } })
    expect(responseFor({ status: "answered", answer: {} }, fields.fields)).toEqual({
      action: "accept",
      content: {},
    })
    expect(responseFor({ status: "cancelled" }, fields.fields)).toEqual({ action: "cancel" })
    expect(responseFor({ status: "pending" as never }, fields.fields)).toEqual({ action: "cancel" })
  })
})
