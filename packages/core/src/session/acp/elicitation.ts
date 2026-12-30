export * as SessionAcpElicitation from "./elicitation.js"

import type {
  CreateElicitationRequest,
  CreateElicitationResponse,
  ElicitationPropertySchema,
  ElicitationSchema,
} from "@agentclientprotocol/sdk"
import type { Form } from "@opencode/schema/form"

type InputField = Exclude<Form.Field, Form.ExternalField>
type FormRequest = Extract<CreateElicitationRequest, { mode: "form" }>

const StringFormats = new Set(["email", "uri", "date", "date-time"] as const)

function nullableString(value: string | null | undefined) {
  return typeof value === "string" ? value : undefined
}

function nullableNumber(value: number | null | undefined) {
  return typeof value === "number" && Number.isFinite(value) ? value : undefined
}

function fieldBase(key: string, property: Record<string, unknown>, required: boolean) {
  const title = nullableString(property.title as string | null | undefined) ?? key
  const description = nullableString(property.description as string | null | undefined)
  return {
    key,
    title,
    ...(description === undefined ? {} : { description }),
    ...(required ? { required: true } : {}),
  }
}

function option(value: string, label: string, description?: string | null) {
  const text = nullableString(description)
  return { value, label: label || value, ...(text === undefined ? {} : { description: text }) }
}

export function isFormRequest(request: CreateElicitationRequest): request is FormRequest {
  if (request.mode !== "form") return false
  const candidate = request as { requestedSchema?: unknown }
  return (
    typeof candidate.requestedSchema === "object" &&
    candidate.requestedSchema !== null &&
    !Array.isArray(candidate.requestedSchema)
  )
}

export function toField(
  key: string,
  property: ElicitationPropertySchema,
  required: boolean,
): InputField | undefined {
  const record = property as unknown as Record<string, unknown>
  const base = fieldBase(key, record, required)
  switch (property.type) {
    case "string": {
      const schema = property as Extract<ElicitationPropertySchema, { type: "string" }>
      const defaultValue = nullableString(schema.default ?? undefined)
      if (schema.oneOf && schema.oneOf.length > 0) {
        return {
          ...base,
          type: "string",
          custom: false,
          options: schema.oneOf.map((item) =>
            option(item.const, nullableString(item.title) ?? item.const, item.description),
          ),
          ...(defaultValue === undefined ? {} : { default: defaultValue }),
        }
      }
      if (schema.enum && schema.enum.length > 0) {
        return {
          ...base,
          type: "string",
          custom: false,
          options: schema.enum.map((value) => option(value, value)),
          ...(defaultValue === undefined ? {} : { default: defaultValue }),
        }
      }
      const format =
        typeof schema.format === "string" && StringFormats.has(schema.format as never)
          ? (schema.format as Form.StringField["format"])
          : undefined
      const minLength = nullableNumber(schema.minLength ?? undefined)
      const maxLength = nullableNumber(schema.maxLength ?? undefined)
      const pattern = nullableString(schema.pattern ?? undefined)
      return {
        ...base,
        type: "string",
        ...(format === undefined ? {} : { format }),
        ...(minLength === undefined ? {} : { minLength: Math.max(0, Math.floor(minLength)) }),
        ...(maxLength === undefined ? {} : { maxLength: Math.max(0, Math.floor(maxLength)) }),
        ...(pattern === undefined ? {} : { pattern }),
        ...(defaultValue === undefined ? {} : { default: defaultValue }),
      }
    }
    case "number":
    case "integer": {
      const schema = property as Extract<ElicitationPropertySchema, { type: "number" | "integer" }>
      const minimum = nullableNumber(schema.minimum ?? undefined)
      const maximum = nullableNumber(schema.maximum ?? undefined)
      const defaultValue = nullableNumber(schema.default ?? undefined)
      return {
        ...base,
        type: property.type,
        ...(minimum === undefined ? {} : { minimum }),
        ...(maximum === undefined ? {} : { maximum }),
        ...(defaultValue === undefined ? {} : { default: defaultValue }),
      }
    }
    case "boolean": {
      const schema = property as Extract<ElicitationPropertySchema, { type: "boolean" }>
      return {
        ...base,
        type: "boolean",
        ...(typeof schema.default === "boolean" ? { default: schema.default } : {}),
      }
    }
    case "array": {
      const schema = property as Extract<ElicitationPropertySchema, { type: "array" }>
      const items = schema.items as unknown as Record<string, unknown> | undefined
      if (!items) return undefined
      const options = Array.isArray(items.anyOf)
        ? (items.anyOf as Array<{ const: string; title?: string | null; description?: string | null }>).map((item) =>
            option(item.const, nullableString(item.title) ?? item.const, item.description),
          )
        : items.type === "string" && Array.isArray(items.enum)
          ? (items.enum as string[]).map((value) => option(value, value))
          : undefined
      if (!options || options.length === 0) return undefined
      const minItems = nullableNumber(schema.minItems ?? undefined)
      const maxItems = nullableNumber(schema.maxItems ?? undefined)
      const defaultValue = Array.isArray(schema.default)
        ? schema.default.filter((value): value is string => typeof value === "string")
        : undefined
      return {
        ...base,
        type: "multiselect",
        custom: false,
        options,
        ...(minItems === undefined ? {} : { minItems: Math.max(0, Math.floor(minItems)) }),
        ...(maxItems === undefined ? {} : { maxItems: Math.max(0, Math.floor(maxItems)) }),
        ...(defaultValue === undefined ? {} : { default: defaultValue }),
      }
    }
    default:
      return undefined
  }
}

export type FormFields =
  | { readonly ok: true; readonly fields: InputField[] }
  | { readonly ok: false }

export function formFields(schema: ElicitationSchema | undefined): FormFields {
  const properties = schema?.properties
  if (!properties) return { ok: true, fields: [] }
  const required = new Set((schema?.required ?? []).filter((key): key is string => typeof key === "string"))
  const fields: InputField[] = []
  for (const [key, property] of Object.entries(properties)) {
    const field = toField(key, property, required.has(key))
    if (!field) return { ok: false }
    fields.push(field)
  }
  return { ok: true, fields }
}

export function canHandle(request: CreateElicitationRequest): boolean {
  return isFormRequest(request) && formFields(request.requestedSchema).ok
}

export function formRequest(
  request: FormRequest,
  sessionID: string,
  fields: readonly InputField[],
): Omit<Form.Info, "id"> {
  const toolCallId =
    "toolCallId" in request && typeof request.toolCallId === "string" && request.toolCallId.length > 0
      ? request.toolCallId
      : undefined
  const schema = request.requestedSchema
  return {
    sessionID,
    title: request.message.trim() || nullableString(schema.title ?? undefined) || "Input requested",
    metadata: {
      kind: "acp-elicitation",
      message: request.message,
      ...(schema.title ? { schemaTitle: schema.title } : {}),
      ...(schema.description ? { schemaDescription: schema.description } : {}),
      ...(toolCallId ? { toolCallId } : {}),
    },
    fields: fields as unknown as Form.Fields,
  }
}

export function responseFor(state: Form.State, fields: readonly InputField[]): CreateElicitationResponse {
  if (state.status !== "answered") return { action: "cancel" }
  const content: Record<string, string | number | boolean | string[]> = {}
  const allowed = new Set(fields.map((field) => field.key))
  for (const [key, value] of Object.entries(state.answer)) {
    if (!allowed.has(key)) continue
    if (Array.isArray(value)) content[key] = [...value]
    else if (typeof value === "string" || typeof value === "number" || typeof value === "boolean") content[key] = value
  }
  return { action: "accept", content }
}
