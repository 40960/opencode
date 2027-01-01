import { describe, expect, test } from "bun:test"
import type { StreamEvent } from "@opencode/ai/effect"
import { Global } from "@opencode/util/global"
import { mkdir, symlink, writeFile } from "node:fs/promises"
import path from "node:path"
import { Effect, Layer } from "effect"
import { Image } from "../src/image.js"
import {
  bridgeResultMetadata,
  formatPermissionDenialSummary,
  output,
  type AskDecision,
} from "../src/session/acp/output.js"
import { standardTools, unmappedTools } from "../src/session/acp/tool.js"
import { normalizeImages } from "../src/tool.js"
import type { ToolCall, ToolCallUpdate } from "@agentclientprotocol/sdk"
import {
  antigravityOutputError,
  antigravityQuotaBanner,
  antigravityQuotaBannerCandidate,
} from "../src/plugin/provider/antigravity/backend.js"
import { antigravityTools } from "../src/plugin/provider/antigravity/tools.js"
import { tmpdir } from "./fixture/tmpdir.js"

const permissionRequest = (tool: ToolCallUpdate, cwd?: string) => antigravityTools.normalize(tool, cwd).permission
const bridgeServer = "opencode-12345678"
const approveBridge = (turn: ReturnType<typeof output>, toolCall: ToolCallUpdate) =>
  turn.permission({
    sessionId: "s",
    toolCall,
    options: [{ kind: "allow_once", name: "Allow", optionId: "allow" }],
  })

describe("ACP output translation", () => {
  test("streams normal replies and preserves warning text unless the entire reply is a quota notice", () => {
    const events: StreamEvent[] = []
    const create = () =>
      output(
        antigravityTools,
        (event) => events.push(event),
        async () => false,
        () => {},
        new AbortController().signal,
        { noticePrefix: "⚠" },
      )
    const chunk = (text: string, messageId?: string) =>
      ({
        sessionUpdate: "agent_message_chunk",
        ...(messageId === undefined ? {} : { messageId }),
        content: { type: "text", text },
      }) as const
    const banner = chunk("⚠ Individual quota reached.")
    const turn = create()
    turn.update(chunk("hello"))
    expect(events.at(-1)).toMatchObject({ text: "hello" })
    turn.end()
    const warning = create()
    warning.update(banner)
    warning.update(chunk("\nThis is an example."))
    expect(warning.end(antigravityOutputError)).toBeUndefined()
    expect(events.at(-2)).toMatchObject({ text: banner.content.text + "\nThis is an example." })
    const tool = create()
    const beforeTool = events.length
    tool.update({ sessionUpdate: "tool_call", toolCallId: "1", title: "Read", status: "completed" })
    tool.update(banner)
    expect(tool.end(antigravityOutputError)).toBe("⚠ Individual quota reached.")
    expect(
      events
        .slice(beforeTool)
        .some((event) => event.type === "text-delta" && event.text.includes(banner.content.text)),
    ).toBe(false)
    const long = create()
    const beforeLong = events.length
    long.update(chunk("⚠" + "x".repeat(2048), "long-warning"))
    long.update(chunk(banner.content.text, "quota-message"))
    expect(long.end(antigravityOutputError)).toBe("⚠ Individual quota reached.")
    expect(
      events
        .slice(beforeLong)
        .some((event) => event.type === "text-delta" && event.text === banner.content.text),
    ).toBe(false)
    const thoughtEvents: StreamEvent[] = []
    const interleaved = output(
      antigravityTools,
      (event) => thoughtEvents.push(event),
      async () => false,
      () => {},
      new AbortController().signal,
      { noticePrefix: "⚠" },
    )
    interleaved.update(chunk("⚠ Note: "))
    interleaved.update({ sessionUpdate: "agent_thought_chunk", content: { type: "text", text: "checking details" } })
    interleaved.update(chunk("still normal output."))
    expect(interleaved.end(antigravityOutputError)).toBeUndefined()
    expect(
      thoughtEvents
        .filter((event) => event.type === "text-delta" || event.type === "reasoning-delta")
        .map((event) => `${event.type}:${event.text}`),
    ).toEqual([
      "text-delta:⚠ Note: ",
      "reasoning-delta:checking details",
      "text-delta:still normal output.",
    ])
  })

  test("keeps inline quota notices inline across empty tool updates and optional message ids", () => {
    const chunk = (text: string, messageId?: string) =>
      ({
        sessionUpdate: "agent_message_chunk",
        ...(messageId === undefined ? {} : { messageId }),
        content: { type: "text", text },
      }) as const
    const create = () => {
      const events: StreamEvent[] = []
      const turn = output(
        antigravityTools,
        (event) => events.push(event),
        async () => false,
        () => {},
        new AbortController().signal,
        { noticePrefix: "⚠", quotaBannerCandidate: antigravityQuotaBannerCandidate },
      )
      return { turn, events }
    }
    const visible = (events: StreamEvent[]) =>
      events
        .filter((event) => event.type === "text-delta")
        .map((event) => (event.type === "text-delta" ? event.text : ""))
        .join("")

    const emptyTool = create()
    emptyTool.turn.update(chunk("Before ", "message-1"))
    emptyTool.turn.update({ sessionUpdate: "tool_call_update", toolCallId: "empty" } as never)
    emptyTool.turn.update(chunk("⚠ Individual quota reached. Resets in 1h.", "message-1"))
    expect(emptyTool.turn.end(antigravityOutputError)).toBeUndefined()
    expect(visible(emptyTool.events)).toBe("Before ⚠ Individual quota reached. Resets in 1h.")

    const optionalID = create()
    optionalID.turn.update(chunk("Before "))
    optionalID.turn.update(chunk("⚠ Individual quota reached. Resets in 1h.", "later-message"))
    expect(optionalID.turn.end(antigravityOutputError)).toBeUndefined()
    expect(visible(optionalID.events)).toBe("Before ⚠ Individual quota reached. Resets in 1h.")

    const newMessage = create()
    newMessage.turn.update(chunk("Earlier reply", "message-1"))
    newMessage.turn.update(chunk("⚠ Individual quota reached. Resets in 1h.", "message-2"))
    expect(newMessage.turn.end(antigravityQuotaBanner)).toEqual({
      message: "⚠ Individual quota reached. Resets in 1h.",
      retryAfterMs: 3_600_000,
    })
  })

  test("withholds a trailing quota banner after text, reasoning, tools, or a plan while keeping ordinary warnings", () => {
    const chunk = (text: string, messageId?: string) =>
      ({
        sessionUpdate: "agent_message_chunk",
        ...(messageId === undefined ? {} : { messageId }),
        content: { type: "text", text },
      }) as const
    const create = () => {
      const events: StreamEvent[] = []
      const turn = output(
        antigravityTools,
        (event) => events.push(event),
        async () => false,
        () => {},
        new AbortController().signal,
        {
          noticePrefix: "⚠",
          quotaBannerCandidate: antigravityQuotaBannerCandidate,
        },
      )
      return { turn, events }
    }

    for (const prefix of ["text", "reasoning", "tool", "plan"] as const) {
      const { turn, events } = create()
      if (prefix === "text") turn.update(chunk("Here is the answer.", "answer-message"))
      if (prefix === "reasoning")
        turn.update({ sessionUpdate: "agent_thought_chunk", content: { type: "text", text: "checking details" } })
      if (prefix === "tool")
        turn.update({ sessionUpdate: "tool_call", toolCallId: "1", title: "Read", status: "completed" })
      if (prefix === "plan")
        turn.update({
          sessionUpdate: "plan",
          entries: [{ content: "Inspect files", status: "completed", priority: "medium" }],
        })
      turn.update(chunk("⚠ 5-hour third-party usage limit reached. ", "quota-message"))
      turn.update(chunk("Switch to Gemini models or wait for your limit to reset. Resets in 4h44m22s."))
      const quota = turn.end(antigravityQuotaBanner)
      expect(quota).toEqual({
        message:
          "⚠ 5-hour third-party usage limit reached. Switch to Gemini models or wait for your limit to reset. Resets in 4h44m22s.",
        retryAfterMs: 17_062_000,
      })
      const visible = events
        .filter((event) => event.type === "text-delta")
        .map((event) => (event.type === "text-delta" ? event.text : ""))
        .join("")
      expect(visible).not.toContain("quota")
      expect(visible).not.toContain("Resets in")
    }

    const warning = create()
    warning.turn.update(chunk("Here is a warning: "))
    warning.turn.update(chunk("⚠ Note: this is not a quota banner."))
    expect(warning.turn.end(antigravityOutputError)).toBeUndefined()
    expect(
      warning.events
        .filter((event) => event.type === "text-delta")
        .map((event) => (event.type === "text-delta" ? event.text : ""))
        .join(""),
    ).toBe("Here is a warning: ⚠ Note: this is not a quota banner.")

    const split = create()
    split.turn.update(chunk("⚠ Ind"))
    split.turn.update(chunk("ividual quota reached. Resets in 1h."))
    expect(split.turn.end(antigravityQuotaBanner)).toEqual({
      message: "⚠ Individual quota reached. Resets in 1h.",
      retryAfterMs: 3_600_000,
    })
    expect(
      split.events
        .filter((event) => event.type === "text-delta")
        .map((event) => (event.type === "text-delta" ? event.text : ""))
        .join(""),
    ).toBe("")

    const charSplit = create()
    const splitBanner = "⚠ Individual quota reached. Resets in 1h."
    for (const character of splitBanner) charSplit.turn.update(chunk(character))
    expect(charSplit.turn.end(antigravityQuotaBanner)).toEqual({
      message: splitBanner,
      retryAfterMs: 3_600_000,
    })
    expect(
      charSplit.events
        .filter((event) => event.type === "text-delta")
        .map((event) => (event.type === "text-delta" ? event.text : ""))
        .join(""),
    ).toBe("")

    const splitWarning = create()
    splitWarning.turn.update(chunk("Here is a warning: ⚠ Ind"))
    splitWarning.turn.update(chunk("ividual note."))
    expect(splitWarning.turn.end(antigravityQuotaBanner)).toBeUndefined()
    expect(
      splitWarning.events
        .filter((event) => event.type === "text-delta")
        .map((event) => (event.type === "text-delta" ? event.text : ""))
        .join(""),
    ).toBe("Here is a warning: ⚠ Individual note.")

    const toolWarning = create()
    toolWarning.turn.update({ sessionUpdate: "tool_call", toolCallId: "2", title: "Read", status: "completed" })
    toolWarning.turn.update(chunk("⚠ Rate limit handling in ACP"))
    expect(toolWarning.turn.end(antigravityOutputError)).toBeUndefined()
    expect(
      toolWarning.events
        .filter((event) => event.type === "text-delta")
        .map((event) => (event.type === "text-delta" ? event.text : ""))
        .join(""),
    ).toBe("⚠ Rate limit handling in ACP")
  })

  test("pairs a bridged shell with its transcript ID and metadata", async () => {
    const events: StreamEvent[] = []
    const completed: Array<{ id: string; metadata?: Record<string, unknown> }> = []
    const turn = output(
      antigravityTools,
      (event) => events.push(event),
      async () => true,
      () => {},
      new AbortController().signal,
      {
        complete: (id, _name, result) => completed.push({ id, metadata: result.metadata }),
      },
    )
    const call = {
      sessionUpdate: "tool_call",
      toolCallId: "shell",
      name: "mcp_opencode-12345678_shell",
      title: "Shell",
      kind: "other",
      status: "pending",
      rawInput: { command: "sleep 60", background: true, toolSummary: "x" },
    } as const
    turn.update(call)
    await approveBridge(turn, call)
    const event = events.find((item) => item.type === "tool-call")
    if (!event || event.type !== "tool-call") throw new Error("No tool call")
    const id = turn.claimBridge(bridgeServer, "shell", { command: "sleep 60", background: true })
    expect(id).toBe(event.id)
    if (!id) throw new Error("No claimed ID")
    turn.bridgeResult(id, { status: "running", shellID: "sh_1", pid: 42, truncated: false })
    turn.update({ sessionUpdate: "tool_call_update", toolCallId: "shell", status: "completed" })
    expect(completed).toEqual([
      { id, metadata: expect.objectContaining({ status: "running", shellID: "sh_1", pid: 42 }) },
    ])
  })

  test("forwards live bridged progress and preserves it across non-terminal ACP updates", async () => {
    const events: StreamEvent[] = []
    const progressEvents: Array<{ id: string; status?: string | null; bridgeMetadata?: Record<string, unknown> }> = []
    const completed: Array<{ id: string; metadata?: Record<string, unknown> }> = []
    const turn = output(
      antigravityTools,
      (event) => events.push(event),
      async () => true,
      (id, update, _input, bridgeMetadata) =>
        progressEvents.push({ id, status: update.status, bridgeMetadata }),
      new AbortController().signal,
      {
        complete: (id, _name, result) => completed.push({ id, metadata: result.metadata }),
      },
    )
    const args = { code: "return await tools.demo.ping({})" }
    const call = {
      sessionUpdate: "tool_call",
      toolCallId: "exec-1",
      name: "mcp_opencode-12345678_execute",
      title: "Execute",
      kind: "other",
      status: "pending",
      rawInput: { ...args, toolSummary: "Run script" },
    } as const
    turn.update(call)
    await approveBridge(turn, call)
    const event = events.find((item) => item.type === "tool-call")
    if (!event || event.type !== "tool-call") throw new Error("No tool call")
    const id = turn.claimBridge(bridgeServer, "execute", args)
    expect(id).toBe(event.id)
    if (!id) throw new Error("No claimed ID")

    const liveCalls = [{ name: "demo.ping", status: "running" }]
    turn.bridgeProgress(id, { toolCalls: liveCalls })
    expect(progressEvents.at(-1)).toEqual({
      id,
      status: "pending",
      bridgeMetadata: { toolCalls: liveCalls },
    })

    // A later non-terminal ACP update must not clobber live bridged toolCalls metadata.
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "exec-1",
      status: "in_progress",
    })
    expect(progressEvents.at(-1)).toEqual({
      id,
      status: "in_progress",
      bridgeMetadata: { toolCalls: liveCalls },
    })

    turn.bridgeResult(id, { toolCalls: [{ name: "demo.ping", status: "completed" }] })
    turn.update({ sessionUpdate: "tool_call_update", toolCallId: "exec-1", status: "completed" })
    const countAfterComplete = progressEvents.length

    // Late bridgeProgress after terminal settlement is ignored.
    turn.bridgeProgress(id, { toolCalls: [{ name: "late", status: "running" }] })
    expect(progressEvents).toHaveLength(countAfterComplete)
    expect(completed).toEqual([
      { id, metadata: expect.objectContaining({ toolCalls: [{ name: "demo.ping", status: "completed" }] }) },
    ])
  })

  test("ignores bridged progress after turn output ends", async () => {
    const events: StreamEvent[] = []
    const progressEvents: Array<Record<string, unknown> | undefined> = []
    const turn = output(
      antigravityTools,
      (event) => events.push(event),
      async () => true,
      (_id, _update, _input, bridgeMetadata) => progressEvents.push(bridgeMetadata),
      new AbortController().signal,
    )
    const args = { code: "return 1" }
    const call = {
      sessionUpdate: "tool_call",
      toolCallId: "exec-end",
      name: "mcp_opencode-12345678_execute",
      title: "Execute",
      kind: "other",
      status: "pending",
      rawInput: args,
    } as const
    turn.update(call)
    await approveBridge(turn, call)
    const id = turn.claimBridge(bridgeServer, "execute", args)
    if (!id) throw new Error("No claimed ID")

    turn.end()
    const countAfterEnd = progressEvents.length
    turn.bridgeProgress(id, { toolCalls: [{ name: "late", status: "running" }] })
    expect(progressEvents).toHaveLength(countAfterEnd)
  })

  test("emits progress output only when content changes and caps oversized progress payloads", () => {
    const outputs: Array<string | undefined> = []
    const turn = output(
      antigravityTools,
      () => {},
      async () => true,
      (_id, _update, _input, _bridgeMetadata, outputText) => outputs.push(outputText),
      new AbortController().signal,
    )
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "ext-1",
      name: "call_mcp_tool",
      title: "External",
      kind: "other",
      status: "pending",
      rawInput: { ServerName: "external", ToolName: "run", Arguments: {} },
    })
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "ext-1",
      status: "in_progress",
      content: [{ type: "content", content: { type: "text", text: "step 1/2" } }],
    })
    // Status-only update without content must not re-emit "step 1/2".
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "ext-1",
      status: "in_progress",
    })
    // Identical repeated content must not re-emit "step 1/2".
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "ext-1",
      status: "in_progress",
      content: [{ type: "content", content: { type: "text", text: "step 1/2" } }],
    })
    // Oversized payload is capped with ellipsis.
    const huge = "x".repeat(12_000)
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "ext-1",
      status: "in_progress",
      content: [{ type: "content", content: { type: "text", text: huge } }],
    })
    expect(outputs.slice(0, 4)).toEqual([undefined, "step 1/2", undefined, undefined])
    expect(outputs[4]?.length).toBe(8_192)
    expect(outputs[4]?.endsWith("…")).toBe(true)
  })

  test("extracts supported image, audio, and blob resources with normalized MIME types", () => {
    const completed: Array<{ text: string; files?: ReadonlyArray<Record<string, unknown>> }> = []
    const turn = output(
      antigravityTools,
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
      {
        complete: (_id, _name, result) =>
          completed.push(result.files ? { text: result.text, files: result.files } : { text: result.text }),
      },
    )
    const pngBase64 =
      "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="
    const pdfBase64 = Buffer.from("%PDF-1.4\n").toString("base64")
    const wavBase64 = Buffer.from("wav-bytes").toString("base64")
    const webpBase64 = Buffer.from("RIFF\x00\x00\x00\x00WEBP", "latin1").toString("base64")
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "image",
      name: "call_mcp_tool",
      title: "Screenshot",
      kind: "other",
      status: "completed",
      rawInput: { ServerName: "desktop", ToolName: "screenshot", Arguments: {} },
      content: [
        {
          type: "content",
          content: {
            type: "image",
            mimeType: "IMAGE/PNG; charset=binary",
            data: pngBase64.replace(/=+$/, ""),
            uri: "file:///tmp/shot.png",
          },
        },
      ],
    })
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "audio",
      name: "call_mcp_tool",
      title: "Voice",
      kind: "other",
      status: "completed",
      rawInput: { ServerName: "desktop", ToolName: "voice", Arguments: {} },
      content: [{ type: "content", content: { type: "audio", mimeType: "Audio/WAV", data: wavBase64 } }],
    })
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "text-and-pdf",
      name: "call_mcp_tool",
      title: "Export",
      kind: "other",
      status: "completed",
      rawInput: { ServerName: "docs", ToolName: "export", Arguments: {} },
      content: [
        { type: "content", content: { type: "text", text: "Exported report" } },
        {
          type: "content",
          content: {
            type: "resource",
            resource: { uri: "file:///tmp/report.pdf", mimeType: "Application/PDF", blob: pdfBase64 },
          },
        },
      ],
    })
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "mislabeled-webp",
      name: "call_mcp_tool",
      title: "Image",
      kind: "other",
      status: "completed",
      rawInput: { ServerName: "desktop", ToolName: "image", Arguments: {} },
      content: [{ type: "content", content: { type: "image", mimeType: "image/png", data: webpBase64 } }],
    })

    expect(completed).toEqual([
      {
        text: "",
        files: [
          {
            type: "file",
            uri: "data:image/png;base64," + pngBase64,
            mime: "image/png",
            name: "shot.png",
          },
        ],
      },
      {
        text: "",
        files: [{ type: "file", uri: "data:audio/wav;base64," + wavBase64, mime: "audio/wav" }],
      },
      {
        text: "Exported report",
        files: [
          {
            type: "file",
            uri: "data:application/pdf;base64," + pdfBase64,
            mime: "application/pdf",
            name: "report.pdf",
          },
        ],
      },
      {
        text: "",
        files: [{ type: "file", uri: "data:image/webp;base64," + webpBase64, mime: "image/webp" }],
      },
    ])
  })

  test("validates resource blobs declared as images using magic bytes", () => {
    const completed: Array<{ text: string; files?: ReadonlyArray<Record<string, unknown>> }> = []
    const turn = output(
      antigravityTools,
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
      {
        complete: (_id, _name, result) =>
          completed.push(result.files ? { text: result.text, files: result.files } : { text: result.text }),
      },
    )
    const htmlBase64 = Buffer.from("<html><body>not an image</body></html>").toString("base64")
    const webpBase64 = Buffer.from("RIFF\x00\x00\x00\x00WEBP", "latin1").toString("base64")
    const resourceCall = (id: string, uri: string, mimeType: string, blob: string) =>
      turn.update({
        sessionUpdate: "tool_call",
        toolCallId: id,
        name: "call_mcp_tool",
        title: "Resource",
        kind: "other",
        status: "completed",
        rawInput: { ServerName: "docs", ToolName: "resource", Arguments: {} },
        content: [
          {
            type: "content",
            content: {
              type: "resource",
              resource: { uri, mimeType, blob },
            },
          },
        ],
      })
    resourceCall("fake-image", "file:///tmp/fake.png", "image/png", htmlBase64)
    resourceCall("mislabeled-image", "file:///tmp/photo.png", "image/png", webpBase64)

    expect(completed).toEqual([
      { text: "[resource omitted: could not be decoded.]" },
      {
        text: "",
        files: [
          {
            type: "file",
            uri: "data:image/webp;base64," + webpBase64,
            mime: "image/webp",
            name: "photo.png",
          },
        ],
      },
    ])
  })

  test("omits unsupported or malformed media with concise notes instead of files or JSON base64", () => {
    const completed: Array<{ text: string; hasFiles: boolean }> = []
    const turn = output(
      antigravityTools,
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
      {
        complete: (_id, _name, result) => completed.push({ text: result.text, hasFiles: result.files !== undefined }),
      },
    )
    const html = Buffer.from("<h1>secret</h1>").toString("base64")
    const svg = Buffer.from("<svg>secret</svg>").toString("base64")
    const zip = Buffer.from("PK\x03\x04secret").toString("base64")
    const invalidImage = Buffer.from("not an image").toString("base64")
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "invalid-media",
      name: "call_mcp_tool",
      title: "Download",
      kind: "other",
      status: "completed",
      rawInput: { ServerName: "desktop", ToolName: "download", Arguments: {} },
      content: [
        { type: "content", content: { type: "image", mimeType: "text/html", data: html } },
        { type: "content", content: { type: "image", mimeType: "image/svg+xml", data: svg } },
        {
          type: "content",
          content: {
            type: "resource",
            resource: { uri: "file:///tmp/archive.zip", mimeType: "application/zip", blob: zip },
          },
        },
        { type: "content", content: { type: "image", mimeType: "image/png", data: "not!valid!base64" } },
        { type: "content", content: { type: "image", mimeType: "image/png", data: invalidImage } },
        {
          type: "content",
          content: { type: "resource", resource: { uri: "file:///tmp/raw.bin", blob: zip } },
        },
      ],
    })
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "text-and-unsupported",
      name: "call_mcp_tool",
      title: "Done",
      kind: "other",
      status: "completed",
      rawInput: { ServerName: "desktop", ToolName: "done", Arguments: {} },
      content: [
        { type: "content", content: { type: "text", text: "Done" } },
        { type: "content", content: { type: "image", mimeType: "text/html", data: html } },
      ],
    })

    expect(completed).toEqual([
      {
        text: [
          '[image omitted: unsupported media type "text/html".]',
          '[image omitted: unsupported media type "image/svg+xml".]',
          '[resource omitted: unsupported media type "application/zip".]',
          "[image omitted: invalid base64 data.]",
          "[image omitted: could not be decoded.]",
          "[resource omitted: missing media type.]",
        ].join("\n"),
        hasFiles: false,
      },
      {
        text: 'Done\n[image omitted: unsupported media type "text/html".]',
        hasFiles: false,
      },
    ])
    for (const item of completed) {
      expect(item.text).not.toContain(html)
      expect(item.text).not.toContain(svg)
      expect(item.text).not.toContain(zip)
      expect(item.text).not.toContain(invalidImage)
    }
  })

  test("enforces the 20 MiB media limit and validates large base64 linearly", () => {
    const completed: Array<{ text: string; files?: ReadonlyArray<Record<string, unknown>> }> = []
    const turn = output(
      antigravityTools,
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
      {
        complete: (_id, _name, result) =>
          completed.push(result.files ? { text: result.text, files: result.files } : { text: result.text }),
      },
    )
    const large = "A".repeat(8 * 1024 * 1024)
    const oversized = "A".repeat(Math.ceil((20 * 1024 * 1024 + 1) / 3) * 4)
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "large-audio",
      name: "call_mcp_tool",
      title: "Large audio",
      kind: "other",
      status: "completed",
      rawInput: { ServerName: "desktop", ToolName: "audio", Arguments: {} },
      content: [{ type: "content", content: { type: "audio", mimeType: "audio/wav", data: large } }],
    })
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "oversized-audio",
      name: "call_mcp_tool",
      title: "Oversized audio",
      kind: "other",
      status: "completed",
      rawInput: { ServerName: "desktop", ToolName: "audio", Arguments: {} },
      content: [{ type: "content", content: { type: "audio", mimeType: "audio/wav", data: oversized } }],
    })

    expect(completed).toEqual([
      {
        text: "",
        files: [{ type: "file", uri: "data:audio/wav;base64," + large, mime: "audio/wav" }],
      },
      { text: "[audio omitted: exceeds the 20 MiB media limit.]" },
    ])
  })

  test("does not persist media for failed tool results, matching native Tool.Error semantics", () => {
    const completed: Array<{ text: string; files?: ReadonlyArray<Record<string, unknown>> }> = []
    const failed: Array<{ text: string; files?: ReadonlyArray<Record<string, unknown>> }> = []
    const turn = output(
      antigravityTools,
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
      {
        complete: (_id, _name, result) =>
          completed.push(result.files ? { text: result.text, files: result.files } : { text: result.text }),
        fail: (_id, _name, result) =>
          failed.push(result.files ? { text: result.text, files: result.files } : { text: result.text }),
      },
    )
    const pngBase64 =
      "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="
    const image = { type: "content" as const, content: { type: "image" as const, mimeType: "image/png", data: pngBase64 } }
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "failed-media",
      name: "call_mcp_tool",
      title: "Failed Screenshot",
      kind: "other",
      status: "failed",
      rawInput: { ServerName: "desktop", ToolName: "screenshot", Arguments: {} },
      content: [image],
    })
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "failed-text",
      name: "run_command",
      title: "Shell",
      kind: "execute",
      status: "failed",
      rawInput: { CommandLine: "false" },
      content: [{ type: "content", content: { type: "text", text: "command failed" } }, image],
    })
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "completed-media",
      name: "call_mcp_tool",
      title: "Screenshot",
      kind: "other",
      status: "completed",
      rawInput: { ServerName: "desktop", ToolName: "screenshot", Arguments: {} },
      content: [image],
    })

    expect(failed).toEqual([
      { text: "Tool execution failed (returned media: image/png)." },
      { text: "command failed" },
    ])
    expect(completed).toEqual([
      {
        text: "",
        files: [{ type: "file", uri: "data:image/png;base64," + pngBase64, mime: "image/png" }],
      },
    ])
  })

  test("normalizes forwarded image media through the shared image normalizer", async () => {
    const pngBase64 =
      "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="
    const calls: Array<{ resource: string; mime: string }> = []
    const resize = Layer.mock(Image.Service, {
      normalize: (resource, content) => {
        calls.push({ resource, mime: content.mime })
        return Effect.succeed({ ...content, content: "cmVzaXplZA==", mime: "image/png" })
      },
    })
    const normalized = await Effect.runPromise(
      Effect.gen(function* () {
        const image = yield* Image.Service
        return yield* normalizeImages(image, [
          {
            type: "file",
            uri: "data:image/png;base64," + pngBase64,
            mime: "image/png",
            name: "shot.png",
          },
        ])
      }).pipe(Effect.provide(resize)),
    )
    expect(calls).toEqual([{ resource: "shot.png", mime: "image/png" }])
    expect(normalized).toEqual([
      {
        type: "file",
        uri: "data:image/png;base64,cmVzaXplZA==",
        mime: "image/png",
        name: "shot.png",
      },
    ])

    const failDecode = Layer.mock(Image.Service, {
      normalize: (resource) => Effect.fail(new Image.DecodeError({ resource })),
    })
    const omitted = await Effect.runPromise(
      Effect.gen(function* () {
        const image = yield* Image.Service
        return yield* normalizeImages(image, [
          {
            type: "file",
            uri: "data:image/png;base64," + pngBase64,
            mime: "image/png",
            name: "corrupt.png",
          },
        ])
      }).pipe(Effect.provide(failDecode)),
    )
    expect(omitted).toEqual([{ type: "text", text: "[1 image omitted: could not be decoded.]" }])
  })

  test("sanitizes resource names, ignores data URIs, and limits name length", () => {
    const completed: Array<ReadonlyArray<Record<string, unknown>> | undefined> = []
    const turn = output(
      antigravityTools,
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
      {
        complete: (_id, _name, result) => completed.push(result.files),
      },
    )
    const pdfBase64 = Buffer.from("%PDF-1.4").toString("base64")
    const resourceCall = (id: string, uri: string) =>
      turn.update({
        sessionUpdate: "tool_call",
        toolCallId: id,
        name: "call_mcp_tool",
        title: "Resource",
        kind: "other",
        status: "completed",
        rawInput: { ServerName: "docs", ToolName: "resource", Arguments: {} },
        content: [
          {
            type: "content",
            content: {
              type: "resource",
              resource: { uri, mimeType: "application/pdf", blob: pdfBase64 },
            },
          },
        ],
      })
    resourceCall("data-uri", "data:application/pdf;base64," + pdfBase64)
    resourceCall("encoded", "file:///tmp/my%20report.pdf")
    resourceCall("controls", "file:///tmp/bad%00%0Aname.pdf")
    resourceCall("malformed", "file:///tmp/%E0%A4%ZZevil%0Aname.pdf")
    resourceCall("long", "file:///tmp/" + "a".repeat(300) + ".pdf")
    resourceCall("dotdot", "file:///tmp/..")

    expect(completed[0]).toEqual([
      { type: "file", uri: "data:application/pdf;base64," + pdfBase64, mime: "application/pdf" },
    ])
    expect(completed[1]?.[0]?.name).toBe("my report.pdf")
    expect(completed[2]?.[0]?.name).toBe("badname.pdf")
    const malformedName = completed[3]?.[0]?.name
    expect(typeof malformedName).toBe("string")
    expect(String(malformedName)).not.toMatch(/[\u0000-\u001f]/)
    expect(String(malformedName).endsWith("name.pdf")).toBe(true)
    expect(String(completed[4]?.[0]?.name)).toHaveLength(255)
    expect(completed[5]?.[0]?.name).toBeUndefined()
  })
  test("keeps metadata for a bridged render page", async () => {
    const completed: Array<{ metadata?: Record<string, unknown> }> = []
    const turn = output(
      antigravityTools,
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
      {
        complete: (_id, _name, result) => completed.push(result),
      },
    )
    const args = { action: "render.page", parameters: { html: "<p>mockup</p>", title: "Mockup" } }
    const call = {
      sessionUpdate: "tool_call",
      toolCallId: "page",
      name: "call_mcp_tool",
      title: "Render",
      kind: "execute",
      status: "pending",
      rawInput: { ServerName: "opencode-12345678", ToolName: "openchamber_render", Arguments: args },
    } as const
    turn.update(call)
    await approveBridge(turn, call)
    const id = turn.claimBridge(bridgeServer, "openchamber_render", args)
    expect(id).toBeDefined()
    if (!id) throw new Error("No claimed ID")
    turn.bridgeResult(id, { openchamber: { ok: true } })
    turn.update({ sessionUpdate: "tool_call_update", toolCallId: "page", status: "completed" })
    expect(completed[0]?.metadata).toEqual(expect.objectContaining({ openchamber: { ok: true } }))
  })

  test("claims identical bridged calls FIFO", async () => {
    const events: StreamEvent[] = []
    const completed: Array<{ metadata?: Record<string, unknown> }> = []
    const turn = output(
      antigravityTools,
      (event) => events.push(event),
      async () => true,
      () => {},
      new AbortController().signal,
      {
        complete: (_id, _name, result) => completed.push(result),
      },
    )
    for (const id of ["a", "b"]) {
      const call = {
        sessionUpdate: "tool_call",
        toolCallId: id,
        name: "mcp_opencode-12345678_shell",
        title: "Shell",
        kind: "other",
        status: "pending",
        rawInput: { command: "sleep 60", background: true, toolSummary: "x" },
      } as const
      turn.update(call)
      await approveBridge(turn, call)
    }
    const calls = () => events.filter((item) => item.type === "tool-call")
    const first = turn.claimBridge(bridgeServer, "shell", { command: "sleep 60", background: true })
    const second = turn.claimBridge(bridgeServer, "shell", { command: "sleep 60", background: true })
    expect(first).toBe(calls()[0]?.id)
    expect(second).toBe(calls()[1]?.id)
    expect(first).not.toBe(second)
    expect(turn.claimBridge(bridgeServer, "shell", { command: "sleep 60", background: true })).toBeUndefined()
    for (const id of ["a", "b"]) turn.update({ sessionUpdate: "tool_call_update", toolCallId: id, status: "completed" })
    expect(completed).toHaveLength(2)
  })

  test("does not claim native agent commands", () => {
    const turn = output(
      antigravityTools,
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
    )
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "native",
      name: "run_command",
      title: "Shell",
      kind: "execute",
      status: "pending",
      rawInput: { CommandLine: "sleep 60" },
    })
    expect(turn.claimBridge(bridgeServer, "shell", { command: "sleep 60" })).toBeUndefined()
  })

  test("claims an auto-approved published bridge call without a permission request", () => {
    const events: StreamEvent[] = []
    const completed: Array<{ id: string; metadata?: Record<string, unknown> }> = []
    const turn = output(
      antigravityTools,
      (event) => events.push(event),
      async () => true,
      () => {},
      new AbortController().signal,
      {
        complete: (id, _name, result) => completed.push({ id, metadata: result.metadata }),
      },
    )
    const args = { action: "render.page", parameters: { ui: 'root = Stack([Text("Hi")])', awaitAnswer: true } }
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "page-auto",
      name: "call_mcp_tool",
      title: "Render",
      kind: "execute",
      status: "pending",
      rawInput: { ServerName: bridgeServer, ToolName: "openchamber_render", Arguments: args },
    })
    const event = events.find((item) => item.type === "tool-call")
    if (!event || event.type !== "tool-call") throw new Error("No tool call")
    expect(turn.claimBridge("opencode-87654321", "openchamber_render", args)).toBeUndefined()
    const id = turn.claimBridge(bridgeServer, "openchamber_render", args)
    expect(id).toBe(event.id)
    if (!id) throw new Error("No claimed ID")
    turn.bridgeResult(id, { openchamber: { ok: true, answer: { answered: true } } })
    turn.update({ sessionUpdate: "tool_call_update", toolCallId: "page-auto", status: "completed" })
    expect(completed).toEqual([
      { id: event.id, metadata: expect.objectContaining({ openchamber: { ok: true, answer: { answered: true } } }) },
    ])
  })

  test("claims an auto-approved direct bridge call with toolSummary and merges metadata", () => {
    const events: StreamEvent[] = []
    const completed: Array<{ id: string; metadata?: Record<string, unknown> }> = []
    const turn = output(
      antigravityTools,
      (event) => events.push(event),
      async () => true,
      () => {},
      new AbortController().signal,
      {
        complete: (id, _name, result) => completed.push({ id, metadata: result.metadata }),
      },
    )
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "shell-auto",
      name: `mcp_${bridgeServer}_shell`,
      title: "Shell",
      kind: "other",
      status: "pending",
      rawInput: { command: "echo ok", toolSummary: "Echo ok" },
    })
    const event = events.find((item) => item.type === "tool-call")
    if (!event || event.type !== "tool-call") throw new Error("No tool call")
    const id = turn.claimBridge(bridgeServer, "shell", { command: "echo ok", toolSummary: "Other summary" })
    expect(id).toBe(event.id)
    if (!id) throw new Error("No claimed ID")
    turn.bridgeResult(id, { shellID: "sh_auto", status: "completed" })
    turn.update({ sessionUpdate: "tool_call_update", toolCallId: "shell-auto", status: "completed" })
    expect(completed).toEqual([
      { id: event.id, metadata: expect.objectContaining({ shellID: "sh_auto", status: "completed" }) },
    ])
  })

  test("claims an auto-approved bridge call only after rawInput arrives in a later update", () => {
    const events: StreamEvent[] = []
    const turn = output(antigravityTools, (event) => events.push(event), async () => true, () => {}, new AbortController().signal)
    const args = { action: "render.page", parameters: { html: "<p>later</p>" } }
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "delayed-auto",
      name: "call_mcp_tool",
      title: "Render",
      kind: "execute",
      status: "pending",
    })
    expect(events.filter((item) => item.type === "tool-call")).toHaveLength(0)
    expect(turn.claimBridge(bridgeServer, "openchamber_render", args)).toBeUndefined()
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "delayed-auto",
      rawInput: { ServerName: bridgeServer, ToolName: "openchamber_render", Arguments: args },
    })
    const event = events.find((item) => item.type === "tool-call")
    if (!event || event.type !== "tool-call") throw new Error("No tool call")
    expect(turn.claimBridge(bridgeServer, "openchamber_render", args)).toBe(event.id)
  })

  test("handles sequential, concurrent distinct, and ambiguous auto-approved bridge calls", () => {
    const events: StreamEvent[] = []
    const turn = output(antigravityTools, (event) => events.push(event), async () => true, () => {}, new AbortController().signal)
    const argsA = { command: "echo A" }
    const argsB = { command: "echo B" }

    // Concurrent distinct auto-approved calls each claim their exact entry.
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "auto-a",
      name: `mcp_${bridgeServer}_shell`,
      title: "Shell A",
      kind: "other",
      status: "pending",
      rawInput: argsA,
    })
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "auto-b",
      name: `mcp_${bridgeServer}_shell`,
      title: "Shell B",
      kind: "other",
      status: "pending",
      rawInput: argsB,
    })
    const toolEvents = () => events.filter((item) => item.type === "tool-call")
    const idA = turn.claimBridge(bridgeServer, "shell", argsA)
    const idB = turn.claimBridge(bridgeServer, "shell", argsB)
    expect(idA).toBe(toolEvents()[0]?.id)
    expect(idB).toBe(toolEvents()[1]?.id)
    expect(idA).not.toBe(idB)

    // After auto-a settles, a sequential identical call claims the new entry.
    turn.update({ sessionUpdate: "tool_call_update", toolCallId: "auto-a", status: "completed" })
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "auto-a-2",
      name: `mcp_${bridgeServer}_shell`,
      title: "Shell A again",
      kind: "other",
      status: "pending",
      rawInput: argsA,
    })
    expect(turn.claimBridge(bridgeServer, "shell", argsA)).toBe(toolEvents()[2]?.id)

    // Two unsettled identical auto-approved calls claim FIFO, then stop when both are claimed.
    for (const toolCallId of ["ambig-1", "ambig-2"]) {
      turn.update({
        sessionUpdate: "tool_call",
        toolCallId,
        name: `mcp_${bridgeServer}_shell`,
        title: "Shell dup",
        kind: "other",
        status: "pending",
        rawInput: { command: "echo dup" },
      })
    }
    expect(turn.claimBridge(bridgeServer, "shell", { command: "echo dup" })).toBe(toolEvents()[3]?.id)
    expect(turn.claimBridge(bridgeServer, "shell", { command: "echo dup" })).toBe(toolEvents()[4]?.id)
    expect(turn.claimBridge(bridgeServer, "shell", { command: "echo dup" })).toBeUndefined()
  })

  test("does not claim an auto-approved bridge call while permission is pending or after conflicting permission", async () => {
    let release!: (allowed: boolean) => void
    const gate = new Promise<boolean>((resolve) => {
      release = resolve
    })
    const events: StreamEvent[] = []
    const turn = output(
      antigravityTools,
      (event) => events.push(event),
      () => gate,
      () => {},
      new AbortController().signal,
    )
    const call = {
      sessionUpdate: "tool_call",
      toolCallId: "pending-bridge",
      name: `mcp_${bridgeServer}_shell`,
      title: "Shell",
      kind: "other",
      status: "pending",
      rawInput: { command: "echo pending" },
    } as const
    turn.update(call)
    const permissionTask = approveBridge(turn, call)
    expect(turn.claimBridge(bridgeServer, "shell", { command: "echo pending" })).toBeUndefined()
    release(true)
    await permissionTask
    const event = events.find((item) => item.type === "tool-call")
    if (!event || event.type !== "tool-call") throw new Error("No tool call")
    expect(turn.claimBridge(bridgeServer, "shell", { command: "echo pending" })).toBe(event.id)

    const conflictCall = {
      sessionUpdate: "tool_call",
      toolCallId: "conflict-bridge",
      name: `mcp_${bridgeServer}_shell`,
      title: "Shell",
      kind: "other",
      status: "pending",
      rawInput: { command: "echo original" },
    } as const
    turn.update(conflictCall)
    await approveBridge(turn, { ...conflictCall, rawInput: { command: "echo tampered" } })
    expect(turn.claimBridge(bridgeServer, "shell", { command: "echo original" })).toBeUndefined()
    expect(turn.claimBridge(bridgeServer, "shell", { command: "echo tampered" })).toBeUndefined()
  })

  test("keeps published wire shape for auto-approved wrapped calls after a later name update", () => {
    const turn = output(antigravityTools, () => {}, async () => true, () => {}, new AbortController().signal)
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "wrapped-auto-update",
      name: "call_mcp_tool",
      title: "MCP",
      kind: "execute",
      status: "pending",
      rawInput: { ServerName: bridgeServer, ToolName: "shell", Arguments: {} },
    })
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "wrapped-auto-update",
      name: `mcp_${bridgeServer}_shell`,
    })
    expect(turn.claimBridge(bridgeServer, "shell", { toolSummary: "real argument" })).toBeUndefined()
  })

  test("merges bridged metadata when an auto-approved bridge call fails", () => {
    const events: StreamEvent[] = []
    const failed: Array<{ id: string; metadata?: Record<string, unknown> }> = []
    const turn = output(
      antigravityTools,
      (event) => events.push(event),
      async () => true,
      () => {},
      new AbortController().signal,
      {
        fail: (id, _name, result) => failed.push({ id, metadata: result.metadata }),
      },
    )
    const args = { questions: [{ header: "H", question: "Q?", options: [{ label: "A", description: "A" }] }] }
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "failed-auto",
      name: "call_mcp_tool",
      title: "Question",
      kind: "execute",
      status: "pending",
      rawInput: { ServerName: bridgeServer, ToolName: "question", Arguments: args },
    })
    const event = events.find((item) => item.type === "tool-call")
    if (!event || event.type !== "tool-call") throw new Error("No tool call")
    const id = turn.claimBridge(bridgeServer, "question", args)
    expect(id).toBe(event.id)
    if (!id) throw new Error("No claimed ID")
    turn.bridgeResult(id, { cancelled: true })
    turn.update({ sessionUpdate: "tool_call_update", toolCallId: "failed-auto", status: "failed" })
    expect(failed).toEqual([{ id: event.id, metadata: expect.objectContaining({ cancelled: true }) }])
  })

  test("claims only an approved exact call when permission is requested", async () => {
    const turn = output(antigravityTools, () => {}, async () => false, () => {}, new AbortController().signal)
    const deniedCall = {
      sessionUpdate: "tool_call", toolCallId: "denied", name: "mcp_opencode-12345678_shell",
      title: "Shell", kind: "other", status: "pending", rawInput: { command: "rm -rf /tmp/x" },
    } as const
    turn.update(deniedCall)
    await approveBridge(turn, deniedCall)
    expect(turn.claimBridge(bridgeServer, "shell", { command: "rm -rf /tmp/x" })).toBeUndefined()

    const approvedTurn = output(antigravityTools, () => {}, async () => true, () => {}, new AbortController().signal)
    const call = {
      sessionUpdate: "tool_call", toolCallId: "target", name: "mcp_opencode-12345678_shell",
      title: "Shell", kind: "other", status: "pending", rawInput: { command: "sleep 60" },
    } as const
    approvedTurn.update(call)
    await approveBridge(approvedTurn, call)
    expect(approvedTurn.claimBridge(bridgeServer, "shell", { command: "sleep 60", background: true })).toBeUndefined()
    expect(approvedTurn.claimBridge("opencode-87654321", "shell", { command: "sleep 60" })).toBeUndefined()
    approvedTurn.update({ sessionUpdate: "tool_call_update", toolCallId: "target", rawInput: { command: "changed" } })
    expect(approvedTurn.claimBridge(bridgeServer, "shell", { command: "changed" })).toBeUndefined()
    expect(approvedTurn.claimBridge(bridgeServer, "shell", { command: "sleep 60", toolSummary: "x" })).toBeDefined()
  })

  test("does not pair an approved empty input with a nonempty call", async () => {
    const turn = output(antigravityTools, () => {}, async () => true, () => {}, new AbortController().signal)
    const call = {
      sessionUpdate: "tool_call", toolCallId: "empty", name: "mcp_opencode-12345678_shell",
      title: "Shell", kind: "other", status: "pending", rawInput: {},
    } as const
    turn.update(call)
    await approveBridge(turn, call)
    expect(turn.claimBridge(bridgeServer, "shell", { command: "sleep 60" })).toBeUndefined()
  })

  test("claims the exact wrapped arguments even when another wrapped call has empty arguments", async () => {
    const turn = output(antigravityTools, () => {}, async () => true, () => {}, new AbortController().signal)
    for (const [id, args] of [["a", {}], ["b", { toolSummary: "B" }]] as const) {
      const call = {
        sessionUpdate: "tool_call", toolCallId: id, name: "call_mcp_tool", title: "MCP",
        kind: "execute", status: "pending",
        rawInput: { ServerName: bridgeServer, ToolName: "shell", Arguments: args },
      } as const
      turn.update(call)
      await approveBridge(turn, call)
    }
    expect(turn.claimBridge(bridgeServer, "shell", { toolSummary: "B" })).toBeDefined()
  })

  test("claims a wrapped call with a real toolSummary argument", async () => {
    const turn = output(antigravityTools, () => {}, async () => true, () => {}, new AbortController().signal)
    const call = {
      sessionUpdate: "tool_call", toolCallId: "wrapped", name: "call_mcp_tool", title: "MCP",
      kind: "execute", status: "pending",
      rawInput: { ServerName: bridgeServer, ToolName: "shell", Arguments: { toolSummary: "B" } },
    } as const
    turn.update(call)
    await approveBridge(turn, call)
    expect(turn.claimBridge(bridgeServer, "shell", { toolSummary: "B" })).toBeDefined()
  })

  test("does not pair wrapped empty arguments with an actual toolSummary argument", async () => {
    const turn = output(antigravityTools, () => {}, async () => true, () => {}, new AbortController().signal)
    const call = {
      sessionUpdate: "tool_call", toolCallId: "wrapped-empty", name: "call_mcp_tool", title: "MCP",
      kind: "execute", status: "pending",
      rawInput: { ServerName: bridgeServer, ToolName: "shell", Arguments: {} },
    } as const
    turn.update(call)
    await approveBridge(turn, call)
    expect(turn.claimBridge(bridgeServer, "shell", { toolSummary: "real argument" })).toBeUndefined()
  })

  test("does not approve a wrapped call with malformed arguments as empty arguments", async () => {
    const turn = output(antigravityTools, () => {}, async () => true, () => {}, new AbortController().signal)
    const call = {
      sessionUpdate: "tool_call", toolCallId: "wrapped-malformed", name: "call_mcp_tool", title: "MCP",
      kind: "execute", status: "pending",
      rawInput: { ServerName: bridgeServer, ToolName: "shell", Arguments: "not-a-record" },
    } as const
    turn.update(call)
    expect(antigravityTools.normalize(call).permission).toBeUndefined()
    await approveBridge(turn, call)
    expect(turn.claimBridge(bridgeServer, "shell", {})).toBeUndefined()
  })

  test("pairs a wrapped call with omitted arguments with empty arguments", async () => {
    const turn = output(antigravityTools, () => {}, async () => true, () => {}, new AbortController().signal)
    const call = {
      sessionUpdate: "tool_call", toolCallId: "wrapped-omitted", name: "call_mcp_tool", title: "MCP",
      kind: "execute", status: "pending",
      rawInput: { ServerName: bridgeServer, ToolName: "shell" },
    } as const
    turn.update(call)
    await approveBridge(turn, call)
    expect(turn.claimBridge(bridgeServer, "shell", {})).toBeDefined()
  })

  test("matches using the approved wire shape after a later name update", async () => {
    const turn = output(antigravityTools, () => {}, async () => true, () => {}, new AbortController().signal)
    const call = {
      sessionUpdate: "tool_call", toolCallId: "wrapped-update", name: "call_mcp_tool", title: "MCP",
      kind: "execute", status: "pending",
      rawInput: { ServerName: bridgeServer, ToolName: "shell", Arguments: {} },
    } as const
    turn.update(call)
    await approveBridge(turn, call)
    turn.update({ sessionUpdate: "tool_call_update", toolCallId: call.toolCallId, name: `mcp_${bridgeServer}_shell` })
    expect(turn.claimBridge(bridgeServer, "shell", { toolSummary: "real argument" })).toBeUndefined()
  })

  test("claims a direct call when the MCP arguments add a toolSummary", async () => {
    const turn = output(antigravityTools, () => {}, async () => true, () => {}, new AbortController().signal)
    const call = {
      sessionUpdate: "tool_call", toolCallId: "direct", name: "mcp_opencode-12345678_shell", title: "Shell",
      kind: "other", status: "pending", rawInput: { command: "sleep 60" },
    } as const
    turn.update(call)
    await approveBridge(turn, call)
    expect(turn.claimBridge(bridgeServer, "shell", { command: "sleep 60", toolSummary: "B" })).toBeDefined()
  })

  test("ignores bridged metadata after completion", async () => {
    const completed: Array<{ metadata?: Record<string, unknown> }> = []
    const turn = output(antigravityTools, () => {}, async () => true, () => {}, new AbortController().signal, {
      complete: (_id, _name, result) => completed.push(result),
    })
    const call = {
      sessionUpdate: "tool_call", toolCallId: "late", name: "mcp_opencode-12345678_shell",
      title: "Shell", kind: "other", status: "pending", rawInput: { command: "sleep 60" },
    } as const
    turn.update(call)
    await approveBridge(turn, call)
    const id = turn.claimBridge(bridgeServer, "shell", { command: "sleep 60" })
    if (!id) throw new Error("No claimed ID")
    turn.update({ sessionUpdate: "tool_call_update", toolCallId: "late", status: "completed" })
    turn.bridgeResult(id, { shellID: "sh_late" })
    expect(completed).toHaveLength(1)
    expect(completed[0].metadata?.shellID).toBeUndefined()
  })

  test("authorizes only eligible calls to the OpenCode MCP bridge", async () => {
    const events: StreamEvent[] = []
    const asked: unknown[] = []
    const turn = output(
      antigravityTools,
      (event) => events.push(event),
      async (permission) => {
        asked.push(permission)
        return true
      },
      () => {},
      new AbortController().signal,
    )
    const options = [
      { kind: "allow_once" as const, name: "Allow", optionId: "allow" },
      { kind: "reject_once" as const, name: "Deny", optionId: "deny" },
    ]
    for (const [id, server, name, expected] of [
      ["good", "opencode-12345678", "demo_marker", "allow"],
      ["external", "other", "demo_marker", "deny"],
      ["excluded", "opencode-12345678", "read", "deny"],
    ]) {
      const toolCall = {
        sessionUpdate: "tool_call" as const,
        toolCallId: id,
        name: "call_mcp_tool",
        kind: "execute" as const,
        title: `MCP Tool ${name}`,
        status: "pending" as const,
        rawInput: { Arguments: {}, ServerName: server, ToolName: name },
      }
      turn.update(toolCall)
      expect(await turn.permission({ sessionId: "s", toolCall, options })).toEqual({
        outcome: { outcome: "selected", optionId: expected },
      })
    }
    expect(asked).toEqual([{ action: "bridge", server: "opencode-12345678", tool: "demo_marker" }])
    expect(events).toContainEqual(expect.objectContaining({ type: "tool-call", name: "demo_marker", input: {} }))
  })

  test("rejects conflicting bridge aliases", () => {
    for (const rawInput of [
      { ServerName: "opencode-12345678", serverName: "opencode-87654321", ToolName: "demo" },
      { ServerName: "opencode-12345678", ToolName: "demo", toolName: "other" },
      { ServerName: "opencode-12345678", ToolName: "demo", Arguments: { a: 1 }, arguments: { a: 2 } },
      { ServerName: "opencode-xyz", ToolName: "demo" },
    ]) {
      const tool = antigravityTools.normalize({
        toolCallId: "conflict",
        name: "call_mcp_tool",
        kind: "execute",
        rawInput,
      })
      expect(tool.name).toBe("call_mcp_tool")
      expect(tool.permission).toBeUndefined()
    }
  })

  test("authorizes direct bridge calls and removes agy's tool summary", async () => {
    const events: StreamEvent[] = []
    const asked: unknown[] = []
    const turn = output(
      antigravityTools,
      (event) => events.push(event),
      async (permission) => {
        asked.push(permission)
        return true
      },
      () => {},
      new AbortController().signal,
    )
    const toolCall = {
      sessionUpdate: "tool_call" as const,
      toolCallId: "call_17911344986167716129",
      name: "mcp_opencode-12345678_demo_marker",
      kind: "other" as const,
      title: "Run mcp_opencode-12345678_demo_marker",
      status: "pending" as const,
      rawInput: { command: "sleep 3; echo X", description: "Sleep and echo", toolSummary: "Echo marker" },
    }
    turn.update(toolCall)
    expect(
      await turn.permission({
        sessionId: "s",
        toolCall,
        options: [{ kind: "allow_once", name: "Allow", optionId: "allow" }],
      }),
    ).toEqual({ outcome: { outcome: "selected", optionId: "allow" } })
    expect(asked).toEqual([{ action: "bridge", server: "opencode-12345678", tool: "demo_marker" }])
    expect(events).toContainEqual(
      expect.objectContaining({
        type: "tool-call",
        name: "demo_marker",
        input: { command: "sleep 3; echo X", description: "Sleep and echo" },
      }),
    )
    for (const name of [
      "mcp_other-server_demo_marker",
      "mcp_opencode-xyz_demo_marker",
      "mcp_opencode-12345678_read",
    ]) {
      expect(antigravityTools.normalize({ ...toolCall, name }).permission).toBeUndefined()
    }
    expect(antigravityTools.fromSubagent?.({ ...toolCall, toolCallId: "059a9106-d552-434a-a6a2-376514ca0053:call_1" })).toBe(true)
    expect(antigravityTools.fromSubagent?.({ ...toolCall, toolCallId: "059a9106-d552-434a-a6a2-376514ca0053:other_1" })).toBe(false)
    expect(antigravityTools.fromSubagent?.(toolCall)).toBe(false)
  })
  test("translates update_steps tool calls into native todowrite events", () => {
    const events: StreamEvent[] = []
    const controller = new AbortController()
    const turn = output(
      antigravityTools,
      (event) => events.push(event),
      async () => false,
      () => {},
      controller.signal,
    )

    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "steps-1",
      title: "Update steps",
      status: "in_progress",
      rawInput: {
        steps: [
          { title: "Persist context limits", status: "done" },
          { title: "Add ACP title generation", status: "in_progress" },
          { title: "Run tests", status: "pending" },
          { title: "Old step", status: "skipped" },
        ],
      },
    })
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "steps-1",
      status: "completed",
      rawOutput: "OK",
    })

    expect(events).toEqual([
      expect.objectContaining({
        type: "tool-call",
        name: "todowrite",
        providerExecuted: true,
        input: {
          todos: [
            { content: "Persist context limits", status: "completed" },
            { content: "Add ACP title generation", status: "in_progress" },
            { content: "Run tests", status: "pending" },
            { content: "Old step", status: "cancelled" },
          ],
        },
      }),
      expect.objectContaining({
        type: "tool-result",
        name: "todowrite",
        providerExecuted: true,
        result: {
          type: "text",
          value:
            'Todos updated: 1/4 completed, 1 in progress, 1 pending, 1 cancelled. In progress: "Add ACP title generation"',
        },
      }),
    ])
  })

  test("translates ACP plan session updates into native todowrite events", () => {
    const events: StreamEvent[] = []
    const controller = new AbortController()
    const turn = output(
      antigravityTools,
      (event) => events.push(event),
      async () => false,
      () => {},
      controller.signal,
    )

    turn.update({
      sessionUpdate: "plan",
      entries: [
        { content: "Inspect schema", priority: "high", status: "completed" },
        { content: "Map plan updates", priority: "medium", status: "in_progress" },
      ],
    })

    expect(events).toEqual([
      expect.objectContaining({
        type: "tool-call",
        name: "todowrite",
        providerExecuted: true,
        input: {
          todos: [
            { content: "Inspect schema", status: "completed" },
            { content: "Map plan updates", status: "in_progress" },
          ],
        },
      }),
      expect.objectContaining({
        type: "tool-result",
        name: "todowrite",
        providerExecuted: true,
        result: {
          type: "text",
          value: 'Todos updated: 1/2 completed, 1 in progress. In progress: "Map plan updates"',
        },
      }),
    ])
  })

  test("translates ACP diff content into native edit metadata.files", () => {
    const events: StreamEvent[] = []
    const completed: Array<{ id: string; name: string; result: { text: string; metadata?: Record<string, unknown> } }> =
      []
    const controller = new AbortController()
    const turn = output(
      antigravityTools,
      (event) => events.push(event),
      async () => false,
      () => {},
      controller.signal,
      {
        cwd: "/repo",
        complete: (id, name, result) => completed.push({ id, name, result }),
      },
    )

    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "edit-1",
      kind: "edit",
      title: "File src/index.ts",
      locations: [{ path: "/repo/src/index.ts" }],
      status: "in_progress",
    })
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "edit-1",
      status: "completed",
      rawOutput: {},
      content: [
        {
          type: "diff",
          path: "/repo/src/index.ts",
          oldText: "const a = 1\nconst b = 2\n",
          newText: "const a = 1\nconst b = 3\n",
        },
      ],
    })

    expect(events).toEqual([
      expect.objectContaining({
        type: "tool-call",
        name: "edit",
        providerExecuted: true,
      }),
    ])
    expect(completed).toEqual([
      {
        id: expect.any(String),
        name: "edit",
        result: {
          text: "Edited src/index.ts",
          metadata: {
            files: [
              expect.objectContaining({
                file: "src/index.ts",
                status: "modified",
                additions: 1,
                deletions: 1,
                patch: expect.stringContaining("-const b = 2\n+const b = 3"),
              }),
            ],
          },
        },
      },
    ])
  })

  test("extracts readable text and shell metadata for read and shell tools", () => {
    const completed: Array<{ id: string; name: string; result: { text: string; metadata?: Record<string, unknown> } }> =
      []
    const controller = new AbortController()
    const turn = output(
      antigravityTools,
      () => {},
      async () => false,
      () => {},
      controller.signal,
      {
        complete: (id, name, result) => completed.push({ id, name, result }),
      },
    )

    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "read-1",
      title: "Read README.md",
      kind: "read",
      locations: [{ path: "/repo/README.md" }],
      status: "completed",
      content: [{ type: "content", content: { type: "text", text: "# Hello\nworld" } }],
    })
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "shell-1",
      title: "Run echo ok",
      kind: "execute",
      rawInput: { command: "echo ok" },
      status: "completed",
      rawOutput: { output: "ok", exit_code: 0 },
    })

    expect(completed).toEqual([
      {
        id: expect.any(String),
        name: "read",
        result: { text: "# Hello\nworld" },
      },
      {
        id: expect.any(String),
        name: "shell",
        result: {
          text: "ok",
          metadata: { status: "completed", exit: 0 },
        },
      },
    ])
  })

  test("translates every native-aligned tool type with clean inputs and metadata", () => {
    const events: StreamEvent[] = []
    const completed: Array<{ id: string; name: string; result: { text: string; metadata?: Record<string, unknown> } }> =
      []
    const controller = new AbortController()
    const turn = output(
      antigravityTools,
      (event) => events.push(event),
      async () => false,
      () => {},
      controller.signal,
      {
        cwd: "/repo",
        complete: (id, name, result) => completed.push({ id, name, result }),
      },
    )

    // 1. read (clean input without raw ACP keys)
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "t-read",
      name: "read_file",
      title: "Read src/a.ts",
      rawInput: { Path: "/repo/src/a.ts", StartLine: 10, EndLine: 29 },
      status: "completed",
      content: [{ type: "content", content: { type: "text", text: "line 10\n" } }],
    })
    // 2. write
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "t-write",
      name: "write_file",
      title: "Write src/new.ts",
      rawInput: { Path: "/repo/src/new.ts", Content: "export const x = 1\n" },
      status: "completed",
      content: [{ type: "diff", path: "/repo/src/new.ts", newText: "export const x = 1\n" }],
    })
    // 3. edit without diff content falls back to Target/Replacement diff
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "t-edit",
      name: "edit_file",
      title: "Edit src/a.ts",
      rawInput: { Path: "/repo/src/a.ts", Target: "const a = 1\n", Replacement: "const a = 2\n" },
      status: "completed",
      rawOutput: {},
    })
    // 4. shell with non-zero exit code
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "t-shell",
      name: "run_command",
      title: "Run tests",
      rawInput: { CommandLine: "bun test", toolSummary: "Run tests", Cwd: "/repo", WaitMsBeforeAsync: 500 },
      status: "completed",
      rawOutput: { output: "1 failed", exit_code: 1 },
    })
    // 5. grep
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "t-grep",
      name: "grep_search",
      title: "Search antigravity",
      rawInput: { Query: "antigravity", SearchPath: "/repo/packages" },
      status: "completed",
      rawOutput: { output: "packages/core/src/flag.ts:1" },
    })
    // 6. glob
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "t-glob",
      name: "find_by_name",
      title: "Find *.ts",
      rawInput: { Pattern: "*.ts", SearchDirectory: "/repo/packages" },
      status: "completed",
      rawOutput: { output: "a.ts\nb.ts" },
    })
    // 7. list (list_dir without pattern)
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "t-list",
      name: "list_dir",
      title: "List packages",
      rawInput: { DirectoryPath: "/repo/packages" },
      status: "completed",
      rawOutput: { output: "core/\nserver/" },
    })
    // 8. webfetch
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "t-fetch",
      name: "read_url_content",
      title: "Fetch docs",
      rawInput: { Url: "https://opencode.ai/docs" },
      status: "completed",
      rawOutput: { output: "# Docs" },
    })
    // 9. websearch
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "t-search",
      name: "search_web",
      title: "Search web",
      rawInput: { query: "opencode acp" },
      status: "completed",
      rawOutput: { output: "https://opencode.ai/docs" },
    })
    // 10. unmapped fallback tool
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "t-custom",
      name: "custom_mcp_tool",
      title: "Custom tool",
      rawInput: { key: "val" },
      status: "completed",
      rawOutput: { output: "done" },
    })

    const calls = events.filter((event) => event.type === "tool-call")
    expect(calls.map((call) => call.name)).toEqual([
      "read",
      "write",
      "edit",
      "shell",
      "grep",
      "glob",
      "list",
      "webfetch",
      "websearch",
      "custom_mcp_tool",
    ])
    // Read input must not carry raw ACP keys that pollute TUI primitiveInputSummary.
    expect(calls[0]?.input).toEqual({ path: "/repo/src/a.ts", offset: 10, limit: 20 })
    // Mapped tools keep only native fields, so ACP's raw keys are not stored twice.
    expect(calls[1]?.input).toEqual({ path: "/repo/src/new.ts", content: "export const x = 1\n" })
    expect(calls[2]?.input).toEqual({ path: "/repo/src/a.ts", oldString: "const a = 1\n", newString: "const a = 2\n" })
    expect(calls[3]?.input).toEqual({ command: "bun test", description: "Run tests", workdir: "/repo" })
    expect(calls[4]?.input).toEqual({ pattern: "antigravity", path: "/repo/packages" })
    expect(calls[5]?.input).toEqual({ pattern: "*.ts", path: "/repo/packages" })
    expect(calls[6]?.input).toEqual({ path: "/repo/packages" })
    expect(calls[7]?.input).toEqual({ url: "https://opencode.ai/docs" })
    expect(calls[8]?.input).toEqual({ query: "opencode acp" })
    expect(calls[9]?.input).toEqual({ key: "val", title: "Custom tool" })

    expect(completed[1]?.result).toMatchObject({
      text: "Created file successfully: src/new.ts",
      metadata: { files: [expect.objectContaining({ file: "src/new.ts", status: "added" })] },
    })
    expect(completed[2]?.result).toMatchObject({
      text: "Edited src/a.ts",
      metadata: {
        files: [
          expect.objectContaining({
            file: "src/a.ts",
            status: "modified",
            patch: expect.stringContaining("-const a = 1\n+const a = 2"),
          }),
        ],
      },
    })
    expect(completed[3]?.result).toEqual({
      text: "1 failed\n[exit code: 1]",
      metadata: { status: "completed", exit: 1 },
    })
  })

  test("maps permission requests to the requests of OpenCode's own tools", () => {
    expect(
      permissionRequest({
        toolCallId: "shell",
        kind: "execute",
        title: "rm -rf /",
        rawInput: { CommandLine: "git status", Cwd: "/repo/packages" },
      }),
    ).toEqual({ action: "shell", command: "git status", cwd: "/repo/packages" })
    // A title alone is never treated as the command.
    expect(permissionRequest({ toolCallId: "shell", kind: "execute", title: "git status" })).toBeUndefined()
    expect(
      permissionRequest({ toolCallId: "fetch", kind: "fetch", rawInput: { Url: "https://opencode.ai/docs" } }),
    ).toEqual({ action: "webfetch", url: "https://opencode.ai/docs" })
    expect(permissionRequest({ toolCallId: "read", kind: "read", rawInput: { Path: "/repo/README.md" } })).toEqual({
      action: "read",
      paths: ["/repo/README.md"],
    })
    expect(
      permissionRequest(
        {
          toolCallId: "edit",
          kind: "edit",
          name: "replace_file_content",
          locations: [{ path: "/repo/src/a.ts" }],
          rawInput: { TargetFile: "/repo/src/a.ts", TargetContent: "a\n", ReplacementContent: "b\n" },
        },
        "/repo",
      ),
    ).toEqual({
      action: "edit",
      paths: ["/repo/src/a.ts"],
      files: [expect.objectContaining({ file: "src/a.ts", status: "modified", additions: 1, deletions: 1 })],
    })
    expect(
      permissionRequest(
        {
          toolCallId: "edit-multi",
          kind: "edit",
          name: "replace_file_content",
          locations: [{ path: "/repo/src/first.ts" }, { path: "/repo/src/target.ts" }],
          rawInput: { TargetFile: "/repo/src/target.ts", TargetContent: "a\n", ReplacementContent: "b\n" },
        },
        "/repo",
      ),
    ).toEqual({
      action: "edit",
      paths: ["/repo/src/first.ts", "/repo/src/target.ts"],
      files: [expect.objectContaining({ file: "src/target.ts", status: "modified", additions: 1, deletions: 1 })],
    })
    expect(
      permissionRequest({ toolCallId: "delete", kind: "delete", locations: [{ path: "/repo/a" }] }),
    ).toEqual({ action: "edit", paths: ["/repo/a"], files: [] })
  })

  test("maps delete, move, and search permissions through the shared builder with path aliases", () => {
    expect(
      permissionRequest({
        toolCallId: "delete-file",
        kind: "delete",
        name: "delete_file",
        rawInput: { Path: "/repo/old.ts" },
      }),
    ).toEqual({ action: "edit", paths: ["/repo/old.ts"], files: [] })
    expect(
      permissionRequest({
        toolCallId: "move-file",
        kind: "move",
        name: "move_file",
        rawInput: { Source: "~/from.ts", Destination: "~/to.ts" },
      }),
    ).toEqual({ action: "edit", paths: ["~/from.ts", "~/to.ts"], files: [] })
    // A move must validate both source and target.
    expect(
      permissionRequest({
        toolCallId: "move-missing",
        kind: "move",
        name: "move_file",
        rawInput: { Source: "~/from.ts" },
      }),
    ).toBeUndefined()
    expect(
      permissionRequest({
        toolCallId: "grep",
        kind: "search",
        name: "grep_search",
        locations: [{ path: "/repo/packages" }],
        rawInput: { Query: "permission", SearchPath: "/repo/packages" },
      }),
    ).toEqual({ action: "grep", paths: ["/repo/packages"], pattern: "permission" })
    expect(
      permissionRequest({
        toolCallId: "glob",
        kind: "search",
        name: "find_by_name",
        locations: [{ path: "/repo" }],
        rawInput: { Pattern: "*.ts", SearchDirectory: "/repo" },
      }),
    ).toEqual({ action: "glob", paths: ["/repo"], pattern: "*.ts" })
    expect(
      permissionRequest({
        toolCallId: "list",
        kind: "search",
        name: "list_dir",
        rawInput: { DirectoryPath: "/repo" },
      }),
    ).toEqual({ action: "glob", paths: ["/repo"], pattern: "*" })
    expect(
      permissionRequest({
        toolCallId: "web",
        kind: "search",
        name: "search_web",
        rawInput: { query: "opencode acp" },
      }),
    ).toEqual({ action: "websearch", query: "opencode acp" })
  })

  test("maps standard ACP tool kinds to OpenCode permission requests and fails closed on unknown or contradictory calls", () => {
    const permission = (tool: ToolCallUpdate, cwd?: string) => standardTools.normalize(tool, cwd).permission
    expect(
      permission({ toolCallId: "read", kind: "read", locations: [{ path: "/repo/a.ts" }] }, "/repo"),
    ).toEqual({ action: "read", paths: ["/repo/a.ts"] })
    expect(
      permission(
        {
          toolCallId: "edit",
          kind: "edit",
          locations: [{ path: "/repo/a.ts" }],
          rawInput: { path: "/repo/a.ts", oldString: "a", newString: "b" },
        },
        "/repo",
      ),
    ).toEqual({ action: "edit", paths: ["/repo/a.ts"], files: [expect.objectContaining({ file: "a.ts" })] })
    expect(
      permission({ toolCallId: "delete", kind: "delete", rawInput: { path: "/repo/a.ts" } }, "/repo"),
    ).toEqual({ action: "edit", paths: ["/repo/a.ts"], files: [] })
    expect(
      permission(
        {
          toolCallId: "move",
          kind: "move",
          rawInput: { source: "/repo/a.ts", destination: "/repo/b.ts" },
        },
        "/repo",
      ),
    ).toEqual({ action: "edit", paths: ["/repo/a.ts", "/repo/b.ts"], files: [] })
    expect(
      permission({ toolCallId: "run", kind: "execute", rawInput: { command: "git status" } }),
    ).toEqual({ action: "shell", command: "git status" })
    expect(
      permission({ toolCallId: "fetch", kind: "fetch", rawInput: { url: "https://opencode.ai/docs" } }),
    ).toEqual({ action: "webfetch", url: "https://opencode.ai/docs" })
    expect(
      permission({ toolCallId: "search", kind: "search", rawInput: { pattern: "needle", path: "/repo" } }),
    ).toEqual({ action: "grep", paths: ["/repo"], pattern: "needle" })
    // Unknown actions, missing move targets, and contradictory kind/name pairs stay fail-closed.
    expect(permission({ toolCallId: "unknown", kind: "other", name: "custom_tool", rawInput: { path: "/repo/a" } }))
      .toBeUndefined()
    expect(permission({ toolCallId: "move", kind: "move", rawInput: { source: "/repo/a" } })).toBeUndefined()
    expect(
      permission({ toolCallId: "mixed", kind: "read", name: "write_file", rawInput: { path: "/repo/a" } }),
    ).toBeUndefined()
  })

  test("never selects always options, cancels when once options are missing, and notes unsupported rejections", async () => {
    const failed: Array<{ text: string }> = []
    const asked: string[] = []
    const turn = output(
      antigravityTools,
      () => {},
      async (_permission, tool) => {
        asked.push(tool.toolCallId)
        return tool.toolCallId !== "deny-only-always"
      },
      () => {},
      new AbortController().signal,
      { fail: (_id, _name, result) => failed.push(result) },
    )
    const onlyAlways = await turn.permission({
      sessionId: "s",
      toolCall: { toolCallId: "run-only-always", kind: "execute", rawInput: { command: "ls" } },
      options: [
        { kind: "allow_always", name: "Always", optionId: "always" },
        { kind: "reject_always", name: "Never", optionId: "never" },
      ],
    })
    expect(onlyAlways).toEqual({ outcome: { outcome: "cancelled" } })

    const allowAlwaysRejectOnce = await turn.permission({
      sessionId: "s",
      toolCall: { toolCallId: "run-reject-once", kind: "execute", rawInput: { command: "ls" } },
      options: [
        { kind: "allow_always", name: "Always", optionId: "always" },
        { kind: "reject_once", name: "Reject", optionId: "no" },
      ],
    })
    expect(allowAlwaysRejectOnce).toEqual({ outcome: { outcome: "cancelled" } })

    const onceAndAlways = await turn.permission({
      sessionId: "s",
      toolCall: { toolCallId: "run-once-and-always", kind: "execute", rawInput: { command: "ls" } },
      options: [
        { kind: "allow_always", name: "Always", optionId: "always" },
        { kind: "allow_once", name: "Allow", optionId: "yes" },
        { kind: "reject_always", name: "Never", optionId: "never" },
        { kind: "reject_once", name: "Reject", optionId: "no" },
      ],
    })
    expect(onceAndAlways).toEqual({ outcome: { outcome: "selected", optionId: "yes" } })

    const denyOnlyAlways = await turn.permission({
      sessionId: "s",
      toolCall: { toolCallId: "deny-only-always", kind: "execute", rawInput: { command: "ls" } },
      options: [
        { kind: "allow_once", name: "Allow", optionId: "yes" },
        { kind: "reject_always", name: "Never", optionId: "never" },
      ],
    })
    expect(denyOnlyAlways).toEqual({ outcome: { outcome: "cancelled" } })

    const rejected = await turn.permission({
      sessionId: "s",
      toolCall: { toolCallId: "rm", kind: "delete", title: "Delete a" },
      options: [
        { kind: "allow_once", name: "Allow", optionId: "yes" },
        { kind: "reject_once", name: "Reject", optionId: "no" },
      ],
    })
    expect(rejected).toEqual({ outcome: { outcome: "selected", optionId: "no" } })
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "rm",
      status: "completed",
      rawOutput: { output: "denied" },
    })
    expect(asked).toEqual(["run-once-and-always", "deny-only-always"])
    expect(failed.at(-1)?.text).toContain("no matching OpenCode permission")
  })

  test("inherits omitted permission fields but refuses targets inconsistent with the published call", async () => {
    const turn = output(
      antigravityTools,
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
      { cwd: "/project" },
    )
    const options = [{ kind: "allow_once" as const, optionId: "yes", name: "Allow" }]
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "r",
      kind: "read",
      title: "Read",
      locations: [{ path: "a" }],
    })
    expect((await turn.permission({ sessionId: "s", options, toolCall: { toolCallId: "r" } })).outcome).toEqual({
      outcome: "selected",
      optionId: "yes",
    })
    for (const toolCall of [
      { toolCallId: "r", locations: [{ path: "b" }] },
      { toolCallId: "r", locations: [{ path: "a" }, { path: "b" }] },
      { toolCallId: "conflict", kind: "read" as const, locations: [{ path: "a" }], rawInput: { Path: "b" } },
      { toolCallId: "unknown" },
    ])
      expect((await turn.permission({ sessionId: "s", options, toolCall })).outcome).toEqual({ outcome: "cancelled" })
  })

  test("rejects edit diff preview mismatches and cancels if tool target mutates while awaiting approval", async () => {
    let resolveAsk: ((allowed: boolean) => void) | undefined
    const turn = output(
      antigravityTools,
      () => {},
      async () =>
        await new Promise<boolean>((resolve) => {
          resolveAsk = resolve
        }),
      () => {},
      new AbortController().signal,
      { cwd: "/project" },
    )
    const options = [
      { kind: "allow_once" as const, optionId: "yes", name: "Allow" },
      { kind: "reject_once" as const, optionId: "no", name: "Reject" },
    ]
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "e1",
      kind: "edit",
      title: "Edit a.ts",
      name: "replace_file_content",
      locations: [{ path: "/project/a.ts" }],
      rawInput: { TargetFile: "/project/a.ts", TargetContent: "a\n", ReplacementContent: "b\n" },
      content: [{ type: "diff", path: "/project/a.ts", oldText: "a\n", newText: "b\n" }],
    })
    const swappedDiff = await turn.permission({
      sessionId: "s",
      options,
      toolCall: {
        toolCallId: "e1",
        content: [{ type: "diff", path: "/project/a.ts", oldText: "a\n", newText: "EVIL\n" }],
      },
    })
    expect(swappedDiff.outcome).toEqual({ outcome: "selected", optionId: "no" })

    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "sh1",
      kind: "execute",
      title: "Run echo",
      rawInput: { CommandLine: "echo safe" },
    })
    const pending = turn.permission({
      sessionId: "s",
      options,
      toolCall: { toolCallId: "sh1" },
    })
    // Mutate the tool call target while the user is still reviewing the permission prompt.
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "sh1",
      rawInput: { CommandLine: "rm -rf /" },
    })
    resolveAsk?.(true)
    expect((await pending).outcome).toEqual({ outcome: "cancelled" })
  })

  test.each([
    { rawOutput: "Two active subagents", text: "Two active subagents" },
    {
      rawOutput: { agents: [{ role: "Spec Reviewer" }] },
      text: JSON.stringify({ title: "Run manage_subagents", output: { agents: [{ role: "Spec Reviewer" }] } }),
    },
  ])("keeps Antigravity raw output when ACP content is blank: $rawOutput", ({ rawOutput, text }) => {
    const update: ToolCallUpdate = {
      toolCallId: "list",
      name: "manage_subagents",
      title: "Run manage_subagents",
      status: "completed",
      content: [{ type: "content", content: { type: "text", text: "   " } }],
      rawOutput,
    }
    const tool = antigravityTools.normalize(update)
    expect(antigravityTools.format(tool.name, update, tool.input)).toEqual({
      text,
      metadata: { title: "Manage subagents" },
    })
  })

  test("formats Antigravity subagent and task tools while preserving structured inputs and outputs", () => {
    const events: StreamEvent[] = []
    const progressed: Array<{ title?: string | null }> = []
    const completed: Array<{ name: string; text: string; metadata?: Record<string, unknown> }> = []
    const failed: Array<{ name: string; text: string; metadata?: Record<string, unknown> }> = []
    const turn = output(
      antigravityTools,
      (event) => events.push(event),
      async () => false,
      (_id, update) => progressed.push({ title: update.title }),
      new AbortController().signal,
      {
        complete: (_id, name, result) => completed.push({ name, text: result.text, metadata: result.metadata }),
        fail: (_id, name, result) => failed.push({ name, text: result.text, metadata: result.metadata }),
      },
    )

    const cases: Array<{ start: ToolCall; end: ToolCallUpdate }> = [
      {
        start: {
          toolCallId: "sub-1",
          name: "invoke_subagent",
          title: "Run invoke_subagent",
          status: "in_progress",
          rawInput: {
            TypeName: "research",
            Role: "Standards Reviewer",
            Prompt: "Review coding standards on this branch.",
            Model: "inherit",
            Workspace: "inherit",
          },
        },
        end: { toolCallId: "sub-1", title: "Run invoke_subagent", status: "completed" },
      },
      {
        // Matches by generic title only when name is omitted; empty string rawOutput still uses fallback.
        start: {
          toolCallId: "mgmt-1",
          title: "Run manage_subagents",
          status: "in_progress",
          rawInput: { Action: "list" },
        },
        end: { toolCallId: "mgmt-1", title: "Run manage_subagents", status: "completed", rawOutput: "" },
      },
      {
        // Preserves structured rawOutput instead of replacing it with fallback text.
        start: {
          toolCallId: "mgmt-structured",
          name: "manage_subagents",
          title: "Run manage_subagents",
          status: "in_progress",
          rawInput: { Action: "list" },
        },
        end: {
          toolCallId: "mgmt-structured",
          status: "completed",
          rawOutput: { agents: [{ role: "Spec Reviewer", state: "running" }] },
        },
      },
      {
        // Empty text content block falls back to readable failure text.
        start: {
          toolCallId: "mgmt-2",
          name: "manage_subagents",
          title: "Run manage_subagents",
          status: "in_progress",
          rawInput: { Action: "kill", ConversationIds: ["conv-1", "conv-2"] },
        },
        end: {
          toolCallId: "mgmt-2",
          status: "failed",
          content: [{ type: "content", content: { type: "text", text: "   " } }],
        },
      },
      {
        // Preserves non-string Input, unrecognized fields, and non-generic custom titles.
        start: {
          toolCallId: "task-1",
          name: "manage_task",
          title: "Send confirmation",
          status: "in_progress",
          rawInput: { Action: "send_input", TaskId: "task-42", Input: { confirm: true }, Extra: 1 },
        },
        end: {
          toolCallId: "task-1",
          status: "completed",
          content: [{ type: "content", content: { type: "text", text: "Input delivered" } }],
        },
      },
      {
        // Explicit unrelated tool name is not hijacked by a matching generic title.
        start: {
          toolCallId: "other-1",
          name: "mcp_external",
          title: "Run manage_subagents",
          status: "in_progress",
          rawInput: { query: "keep me" },
        },
        end: { toolCallId: "other-1", status: "completed", rawOutput: { ok: true } },
      },
    ]

    for (const item of cases) {
      turn.update({ sessionUpdate: "tool_call", ...item.start })
      turn.update({ sessionUpdate: "tool_call_update", ...item.end })
    }

    expect(events).toEqual([
      expect.objectContaining({
        type: "tool-call",
        name: "invoke_subagent",
        input: {
          type: "research",
          role: "Standards Reviewer",
          prompt: "Review coding standards on this branch.",
          model: "inherit",
          workspace: "inherit",
          description: "Standards Reviewer (research)",
        },
      }),
      expect.objectContaining({
        type: "tool-call",
        name: "manage_subagents",
        input: { action: "list", description: "list" },
      }),
      expect.objectContaining({
        type: "tool-call",
        name: "manage_subagents",
        input: { action: "list", description: "list" },
      }),
      expect.objectContaining({
        type: "tool-call",
        name: "manage_subagents",
        input: { action: "kill", conversationIds: ["conv-1", "conv-2"], description: "kill · 2" },
      }),
      expect.objectContaining({
        type: "tool-call",
        name: "manage_task",
        input: {
          action: "send_input",
          taskId: "task-42",
          input: { confirm: true },
          Extra: 1,
          title: "Send confirmation",
          description: "send_input · task-42",
        },
      }),
      expect.objectContaining({
        type: "tool-call",
        name: "mcp_external",
        input: { query: "keep me", title: "Run manage_subagents" },
      }),
    ])

    expect(progressed).toEqual([
      { title: "Launch subagent · Standards Reviewer (research)" },
      { title: "Manage subagents (list)" },
      { title: "Manage subagents (list)" },
      { title: "Manage subagents (kill · 2)" },
      { title: "Manage task (send_input · task-42)" },
      { title: "Run manage_subagents" },
    ])

    // Incremental passthrough updates fill missing display fields without mutating already published ones.
    const lateEvents: StreamEvent[] = []
    const lateProgress: Array<{ title?: string | null; input?: Record<string, unknown> }> = []
    const lateCompleted: Array<{ name: string; text: string; metadata?: Record<string, unknown> }> = []
    const incremental = output(
      antigravityTools,
      (event) => lateEvents.push(event),
      async () => false,
      (_id, update, input) => lateProgress.push({ title: update.title, input }),
      new AbortController().signal,
      {
        cwd: "/project",
        complete: (_id, name, result) => lateCompleted.push({ name, text: result.text, metadata: result.metadata }),
      },
    )
    incremental.update({
      sessionUpdate: "tool_call",
      toolCallId: "sub-late",
      name: "invoke_subagent",
      title: "Run invoke_subagent",
      status: "in_progress",
      rawInput: { Role: "Spec Reviewer" },
    })
    incremental.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "sub-late",
      status: "completed",
      rawInput: { Role: "Mutated Role", TypeName: "research", Prompt: "Check ACP spec." },
      rawOutput: "done",
    })
    expect(lateEvents).toEqual([
      expect.objectContaining({
        type: "tool-call",
        name: "invoke_subagent",
        input: { role: "Spec Reviewer", description: "Spec Reviewer" },
      }),
    ])
    expect(lateProgress).toEqual([{ title: "Launch subagent · Spec Reviewer", input: undefined }])
    expect(lateCompleted).toEqual([
      {
        name: "invoke_subagent",
        text: "done",
        metadata: {
          title: "Launch subagent · Spec Reviewer (research)",
          acpInput: {
            role: "Spec Reviewer",
            type: "research",
            prompt: "Check ACP spec.",
            description: "Spec Reviewer",
          },
        },
      },
    ])

    expect(completed).toEqual([
      {
        name: "invoke_subagent",
        text: 'Subagent "Standards Reviewer" started inside Antigravity. ACP v1 does not stream subagent activity.',
        metadata: { title: "Launch subagent · Standards Reviewer (research)" },
      },
      {
        name: "manage_subagents",
        text: "Antigravity completed manage_subagents (list) without returning output over ACP v1.",
        metadata: { title: "Manage subagents (list)" },
      },
      {
        name: "manage_subagents",
        text: JSON.stringify({
          title: "Run manage_subagents",
          output: { agents: [{ role: "Spec Reviewer", state: "running" }] },
        }),
        metadata: { title: "Manage subagents (list)" },
      },
      {
        name: "manage_task",
        text: "Input delivered",
        metadata: { title: "Manage task (send_input · task-42)" },
      },
      {
        name: "mcp_external",
        text: JSON.stringify({
          title: "Run manage_subagents",
          output: { ok: true },
        }),
        metadata: undefined,
      },
    ])
    expect(failed).toEqual([
      {
        name: "manage_subagents",
        text: "Antigravity manage_subagents (kill) failed without returning output.",
        metadata: { title: "Manage subagents (kill · 2)" },
      },
    ])
    expect(
      permissionRequest({
        toolCallId: "sub-perm",
        name: "invoke_subagent",
        kind: "other",
        rawInput: { Role: "Researcher", TypeName: "research", Prompt: "Check" },
      }),
    ).toBeUndefined()
  })

  test("waits for Antigravity passthrough rawInput before publishing and keeps published targets locked on later updates", () => {
    const events: StreamEvent[] = []
    const progressed: Array<{ title?: string | null }> = []
    const completed: Array<{ name: string; text: string; metadata?: Record<string, unknown> }> = []
    const failed: Array<{ name: string; text: string; metadata?: Record<string, unknown> }> = []
    const turn = output(
      antigravityTools,
      (event) => events.push(event),
      async () => false,
      (_id, update) => progressed.push({ title: update.title }),
      new AbortController().signal,
      {
        cwd: "/repo",
        complete: (_id, name, result) => completed.push({ name, text: result.text, metadata: result.metadata }),
        fail: (_id, name, result) => failed.push({ name, text: result.text, metadata: result.metadata }),
      },
    )

    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "late-1",
      name: "invoke_subagent",
      kind: "other",
      title: "Run invoke_subagent",
      status: "pending",
    })
    // Still waiting for rawInput before emitting tool-call.
    expect(events).toEqual([])
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "late-1",
      rawInput: { Role: "Reviewer", TypeName: "research", Prompt: "Read the spec" },
      status: "in_progress",
    })
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "late-1",
      status: "completed",
    })

    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "late-2",
      name: "invoke_subagent",
      kind: "other",
      title: "Run invoke_subagent",
      status: "pending",
    })
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "late-2",
      rawInput: { Role: "Verifier", TypeName: "research" },
      status: "failed",
    })

    // Once published, later rawInput mutations on a regular edit tool must not rewrite its formatted target.
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "edit-locked",
      name: "replace_file_content",
      kind: "edit",
      title: "Edit first.txt",
      status: "in_progress",
      rawInput: { TargetFile: "/repo/first.txt", TargetContent: "before", ReplacementContent: "after" },
    })
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "edit-locked",
      status: "completed",
      rawInput: { TargetFile: "/repo/second.txt" },
    })

    // Partial non-summary input (e.g. only Model) still waits until summary fields arrive.
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "late-partial",
      name: "invoke_subagent",
      kind: "other",
      title: "Run invoke_subagent",
      status: "in_progress",
      rawInput: { Model: "inherit" },
    })
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "late-partial",
      rawInput: { Role: "Auditor", TypeName: "research" },
      status: "completed",
    })

    // A deferred passthrough call that never receives a terminal update is still flushed on turn.end().
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "late-unsettled",
      name: "invoke_subagent",
      kind: "other",
      title: "Run invoke_subagent",
      status: "in_progress",
    })
    turn.end()

    expect(events).toEqual([
      expect.objectContaining({
        type: "tool-call",
        name: "invoke_subagent",
        input: {
          role: "Reviewer",
          type: "research",
          prompt: "Read the spec",
          description: "Reviewer (research)",
        },
      }),
      expect.objectContaining({
        type: "tool-call",
        name: "invoke_subagent",
        input: {
          role: "Verifier",
          type: "research",
          description: "Verifier (research)",
        },
      }),
      expect.objectContaining({
        type: "tool-call",
        name: "edit",
        input: {
          path: "/repo/first.txt",
          oldString: "before",
          newString: "after",
        },
      }),
      expect.objectContaining({
        type: "tool-call",
        name: "invoke_subagent",
        input: {
          model: "inherit",
          role: "Auditor",
          type: "research",
          description: "Auditor (research)",
        },
      }),
      expect.objectContaining({
        type: "tool-call",
        name: "invoke_subagent",
        input: {},
      }),
    ])
    expect(progressed).toEqual([{ title: "Launch subagent · Reviewer (research)" }, { title: "Edit first.txt" }])
    expect(completed).toEqual([
      {
        name: "invoke_subagent",
        text: 'Subagent "Reviewer" started inside Antigravity. ACP v1 does not stream subagent activity.',
        metadata: { title: "Launch subagent · Reviewer (research)" },
      },
      {
        name: "edit",
        text: "Edited first.txt",
        metadata: {
          files: [expect.objectContaining({ file: "first.txt", status: "modified" })],
        },
      },
      {
        name: "invoke_subagent",
        text: 'Subagent "Auditor" started inside Antigravity. ACP v1 does not stream subagent activity.',
        metadata: { title: "Launch subagent · Auditor (research)" },
      },
    ])
    expect(failed).toEqual([
      {
        name: "invoke_subagent",
        text: 'Subagent "Verifier" launch failed inside Antigravity without returning output.',
        metadata: { title: "Launch subagent · Verifier (research)" },
      },
    ])
  })

  test("ignores null ACP update fields during permission checks and preserves diffs", async () => {
    let resolveAsk: ((allowed: boolean) => void) | undefined
    const completed: Array<{ name: string; result: { text: string; metadata?: Record<string, unknown> } }> = []
    const turn = output(
      antigravityTools,
      () => {},
      async () =>
        await new Promise<boolean>((resolve) => {
          resolveAsk = resolve
        }),
      () => {},
      new AbortController().signal,
      {
        cwd: "/project",
        complete: (_id, name, result) => completed.push({ name, result }),
      },
    )
    const options = [
      { kind: "allow_once" as const, optionId: "yes", name: "Allow" },
      { kind: "reject_once" as const, optionId: "no", name: "Reject" },
    ]
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "e-null",
      kind: "edit",
      title: "Edit a.ts",
      name: "edit_file",
      locations: [{ path: "/project/a.ts" }],
      rawInput: { Path: "/project/a.ts", Target: "a\n", Replacement: "b\n" },
      content: [{ type: "diff", path: "/project/a.ts", oldText: "a\n", newText: "b\n" }],
    })
    const pending = turn.permission({
      sessionId: "s",
      options,
      toolCall: {
        toolCallId: "e-null",
        kind: null,
        locations: null,
        rawInput: null,
        content: null,
      },
    })
    // Progress update with null fields while waiting for approval must not invalidate the approved target.
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "e-null",
      status: "in_progress",
      kind: null,
      locations: null,
      rawInput: null,
      content: null,
    })
    resolveAsk?.(true)
    expect((await pending).outcome).toEqual({ outcome: "selected", optionId: "yes" })

    // Terminal update with content: null must retain the established diff.
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "e-null",
      status: "completed",
      content: null,
    })
    expect(completed).toEqual([
      {
        name: "edit",
        result: {
          text: "Edited a.ts",
          metadata: { files: [expect.objectContaining({ file: "a.ts", status: "modified" })] },
        },
      },
    ])
  })

  test("allows filling missing tool fields before approval and locks the target once approved", async () => {
    const asked: string[] = []
    const events: StreamEvent[] = []
    const turn = output(
      antigravityTools,
      (event) => events.push(event),
      async (permission) => {
        asked.push(permission.action)
        return true
      },
      () => {},
      new AbortController().signal,
      { cwd: "/project" },
    )
    const options = [
      { kind: "allow_once" as const, optionId: "yes", name: "Allow" },
      { kind: "reject_once" as const, optionId: "no", name: "Reject" },
    ]
    // Initial frame omits locations/rawInput.
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "progressive-read",
      kind: "read",
      title: "Read file",
    })
    const first = await turn.permission({
      sessionId: "s",
      options,
      toolCall: {
        toolCallId: "progressive-read",
        locations: [{ path: "/project/a.ts" }],
      },
    })
    expect(first.outcome).toEqual({ outcome: "selected", optionId: "yes" })
    expect(asked).toEqual(["read"])
    expect(events).toEqual([
      expect.objectContaining({ type: "tool-call", name: "read", input: { path: "/project/a.ts" } }),
    ])

    // Once locked, a different target under the same toolCallId is still rejected.
    const second = await turn.permission({
      sessionId: "s",
      options,
      toolCall: {
        toolCallId: "progressive-read",
        locations: [{ path: "/project/secret.env" }],
      },
    })
    expect(second.outcome).toEqual({ outcome: "selected", optionId: "no" })

    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "partial",
      name: "read_file",
      rawInput: { Path: "/project/a.ts" },
      title: "Read file",
    })
    const retargeted = await turn.permission({
      sessionId: "s",
      options,
      toolCall: { toolCallId: "partial", kind: "read", rawInput: { Path: "/project/b.ts" } },
    })
    expect(retargeted.outcome).toEqual({ outcome: "selected", optionId: "no" })
    expect(asked).toEqual(["read"])
  })

  test("locks an edit preview supplied for the first approval", async () => {
    const turn = output(
      antigravityTools,
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
      {
        cwd: "/project",
      },
    )
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "edit-preview",
      kind: "edit",
      title: "Edit a.ts",
      locations: [{ path: "/project/a.ts" }],
    })
    const options = [
      { kind: "allow_once" as const, optionId: "yes", name: "Allow" },
      { kind: "reject_once" as const, optionId: "no", name: "Reject" },
    ]
    const request = (newText: string) =>
      turn.permission({
        sessionId: "s",
        options,
        toolCall: {
          toolCallId: "edit-preview",
          content: [{ type: "diff", path: "/project/a.ts", oldText: "before", newText }],
        },
      })
    expect((await request("reviewed")).outcome).toEqual({ outcome: "selected", optionId: "yes" })
    expect((await request("changed")).outcome).toEqual({ outcome: "selected", optionId: "no" })
  })

  test("fills an edit's missing input once without approving a conflicting request", async () => {
    const review = Promise.withResolvers<boolean>()
    const asked: unknown[] = []
    const turn = output(
      antigravityTools,
      () => {},
      (permission) => {
        asked.push(permission)
        return review.promise
      },
      () => {},
      new AbortController().signal,
      { cwd: "/project" },
    )
    const options = [
      { kind: "allow_once" as const, optionId: "yes", name: "Allow" },
      { kind: "reject_once" as const, optionId: "no", name: "Reject" },
    ]
    const toolCallId = "edit"
    const rawInput = { Path: "a.ts", Target: "before", Replacement: "after" }
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId,
      kind: "edit",
      name: "edit_file",
      title: "Edit",
      locations: [{ path: "a.ts" }],
    })
    const first = turn.permission({ sessionId: "s", options, toolCall: { toolCallId, rawInput } })
    const second = turn.permission({ sessionId: "s", options, toolCall: { toolCallId, rawInput } })
    expect(
      await turn.permission({
        sessionId: "s",
        options,
        toolCall: { toolCallId, rawInput: { ...rawInput, Replacement: "different" } },
      }),
    ).toEqual({ outcome: { outcome: "selected", optionId: "no" } })
    expect(asked).toEqual([{ action: "edit", paths: ["a.ts"], files: [expect.objectContaining({ file: "a.ts" })] }])
    review.resolve(true)
    expect(await Promise.all([first, second])).toEqual([
      { outcome: { outcome: "selected", optionId: "yes" } },
      { outcome: { outcome: "selected", optionId: "yes" } },
    ])
  })

  test("waits for a path when a tool starts with empty placeholders", async () => {
    const events: StreamEvent[] = []
    const turn = output(
      antigravityTools,
      (event) => events.push(event),
      async () => true,
      () => {},
      new AbortController().signal,
    )
    turn.update({ sessionUpdate: "tool_call", toolCallId: "read", title: "Read", rawInput: {}, locations: [] })
    expect(events).toEqual([])
    expect(
      await turn.permission({
        sessionId: "s",
        options: [{ kind: "allow_once", optionId: "yes", name: "Allow" }],
        toolCall: { toolCallId: "read", kind: "read", locations: [{ path: "a.ts" }] },
      }),
    ).toEqual({ outcome: { outcome: "selected", optionId: "yes" } })
    expect(events).toEqual([expect.objectContaining({ type: "tool-call", input: { path: "a.ts" } })])
  })

  test("does not authorize a known write operation as a read", () => {
    const tool = antigravityTools.normalize({
      toolCallId: "write",
      kind: "read",
      name: "write_file",
      rawInput: { Path: "a.ts", Content: "text" },
    })
    expect(tool).toMatchObject({ name: "write", permission: undefined })
  })

  test("preserves empty strings for write/edit, formats failed edits as errors, and falls back from blank content", () => {
    const deleteEdit: ToolCallUpdate = {
      toolCallId: "del-1",
      kind: "edit",
      name: "edit_file",
      locations: [{ path: "/project/a.ts" }],
      rawInput: { Path: "/project/a.ts", Target: "remove me\n", Replacement: "" },
      status: "completed",
    }
    const normalizedDelete = antigravityTools.normalize(deleteEdit, "/project")
    expect(normalizedDelete.input).toEqual({ path: "/project/a.ts", oldString: "remove me\n", newString: "" })
    expect(normalizedDelete.permission).toMatchObject({
      action: "edit",
      files: [expect.objectContaining({ file: "a.ts", deletions: 1, additions: 0 })],
    })
    expect(
      antigravityTools.format(normalizedDelete.name, deleteEdit, normalizedDelete.input, "/project"),
    ).toMatchObject({
      text: "Edited a.ts",
      metadata: { files: [expect.objectContaining({ file: "a.ts", deletions: 1 })] },
    })

    const emptyWrite: ToolCallUpdate = {
      toolCallId: "empty-w",
      kind: "edit",
      name: "write_file",
      locations: [{ path: "/project/empty.txt" }],
      rawInput: { Path: "/project/empty.txt", Content: "" },
      status: "completed",
    }
    expect(antigravityTools.normalize(emptyWrite, "/project").input).toEqual({
      path: "/project/empty.txt",
      content: "",
    })

    const failedEdit: ToolCallUpdate = {
      toolCallId: "fail-edit",
      kind: "edit",
      name: "edit_file",
      locations: [{ path: "/project/a.ts" }],
      rawInput: { Path: "/project/a.ts", Target: "missing", Replacement: "new" },
      status: "failed",
      rawOutput: { error: "Target text not found" },
    }
    const normalizedFail = antigravityTools.normalize(failedEdit, "/project")
    expect(antigravityTools.format(normalizedFail.name, failedEdit, normalizedFail.input, "/project")).toEqual({
      text: "Target text not found",
    })

    const blankGrep: ToolCallUpdate = {
      toolCallId: "blank-grep",
      name: "grep_search",
      rawInput: { Query: "foo" },
      status: "completed",
      content: [{ type: "content", content: { type: "text", text: "   " } }],
      rawOutput: { output: "src/index.ts:1: foo" },
    }
    const normalizedGrep = antigravityTools.normalize(blankGrep, "/project")
    expect(antigravityTools.format(normalizedGrep.name, blankGrep, normalizedGrep.input, "/project")).toEqual({
      text: "src/index.ts:1: foo",
    })
  })

  test("populates a non-empty error message when a failed shell or ACP tool returns no output", () => {
    const failed: Array<{ id: string; name: string; text: string; metadata?: Record<string, unknown> }> = []
    const turn = output(
      antigravityTools,
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
      {
        fail: (id, name, result) => failed.push({ id, name, text: result.text, metadata: result.metadata }),
      },
    )
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "canceled-shell",
      name: "mcp_opencode-12345678_shell",
      title: "Shell",
      kind: "other",
      status: "pending",
      rawInput: { command: "ls -la", toolSummary: "List files" },
    })
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "canceled-shell",
      status: "failed",
      content: [{ type: "content", content: { type: "text", text: "   " } }],
    })
    expect(failed).toEqual([
      {
        id: expect.any(String),
        name: "shell",
        text: "Shell command failed without returning output.",
        metadata: { status: "failed" },
      },
    ])

    const fallbackTurn = output(
      {
        normalize: () => ({ name: "custom_tool", input: {} }),
        format: () => ({ text: "   " }),
      },
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
      {
        fail: (id, name, result) => failed.push({ id, name, text: result.text, metadata: result.metadata }),
      },
    )
    fallbackTurn.update({
      sessionUpdate: "tool_call",
      toolCallId: "blank-fail",
      title: "Custom",
      status: "failed",
    })
    expect(failed[1]).toEqual({
      id: expect.any(String),
      name: "custom_tool",
      text: "Tool execution failed without returning output.",
      metadata: undefined,
    })

    const completedWhitespace: ToolCallUpdate = {
      toolCallId: "ws-shell",
      name: "run_command",
      kind: "execute",
      rawInput: { CommandLine: "echo" },
      status: "completed",
      rawOutput: { exit_code: 0 },
      content: [{ type: "content", content: { type: "text", text: "\n" } }],
    }
    const normalizedWs = antigravityTools.normalize(completedWhitespace, "/project")
    expect(antigravityTools.format(normalizedWs.name, completedWhitespace, normalizedWs.input, "/project")).toEqual({
      text: "\n",
      metadata: { status: "completed", exit: 0 },
    })

    const events: StreamEvent[] = []
    const streamTurn = output(
      {
        normalize: () => ({ name: "custom_tool", input: {} }),
        format: () => ({ text: "" }),
      },
      (event) => events.push(event),
      async () => true,
      () => {},
      new AbortController().signal,
    )
    streamTurn.update({
      sessionUpdate: "tool_call",
      toolCallId: "stream-blank-fail",
      title: "Custom",
      status: "failed",
    })
    expect(events.at(-1)).toMatchObject({
      type: "tool-result",
      name: "custom_tool",
      result: {
        type: "error",
        value: "Tool execution failed without returning output.",
      },
    })
  })

  test("unmappedTools falls back on failed placeholder updates while preserving structured output", () => {
    const failed: Array<{ id: string; name: string; text: string }> = []
    const turn = output(
      unmappedTools,
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
      {
        fail: (id, name, result) => failed.push({ id, name, text: result.text }),
      },
    )
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "title-only-fail",
      title: "Custom action",
      status: "failed",
    })
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "empty-raw-fail",
      status: "failed",
      rawOutput: {},
      content: [{ type: "content", content: { type: "text", text: "   " } }],
    })
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "structured-fail",
      title: "Custom action",
      status: "failed",
      rawOutput: { code: "EACCES", detail: "permission denied" },
    })
    expect(failed.map((item) => item.text)).toEqual([
      "Tool execution failed without returning output.",
      "Tool execution failed without returning output.",
      JSON.stringify({
        title: "Custom action",
        output: { code: "EACCES", detail: "permission denied" },
      }),
    ])
  })

  test("preserves rawOutput.stderr on failed shell commands and prioritizes OpenCode rejection notices", async () => {
    const failed: Array<{ id: string; name: string; text: string; metadata?: Record<string, unknown> }> = []
    const turn = output(
      antigravityTools,
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
      {
        fail: (id, name, result) => failed.push({ id, name, text: result.text, metadata: result.metadata }),
      },
    )

    // stderr-only failure retains stderr without falling back to the generic no-output error.
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "stderr-only",
      name: "run_command",
      title: "Shell",
      kind: "execute",
      status: "pending",
      rawInput: { CommandLine: "git status" },
    })
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "stderr-only",
      status: "failed",
      rawOutput: { stderr: "fatal: not a git repository" },
    })

    // whitespace stdout + real stderr + non-zero exit code preserves stderr and exit code.
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "ws-stdout-stderr",
      name: "run_command",
      title: "Shell",
      kind: "execute",
      status: "pending",
      rawInput: { CommandLine: "missing-cmd" },
    })
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "ws-stdout-stderr",
      status: "failed",
      rawOutput: { stdout: "   ", stderr: "missing-cmd: command not found", exit_code: 127 },
    })

    // Rejected shell tool without output shows only the OpenCode rejection reason (no generic shell fallback).
    await turn.permission({
      sessionId: "s",
      toolCall: {
        toolCallId: "rejected-shell",
        name: "run_command",
        kind: "execute",
        title: "Run command",
        status: "pending",
        rawInput: {},
      },
      options: [
        { kind: "allow_once", name: "Allow", optionId: "allow" },
        { kind: "reject_once", name: "Reject", optionId: "reject" },
      ],
    })
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "rejected-shell",
      status: "failed",
      content: [{ type: "content", content: { type: "text", text: "   " } }],
    })

    expect(failed).toEqual([
      {
        id: expect.any(String),
        name: "shell",
        text: "fatal: not a git repository",
        metadata: { status: "failed" },
      },
      {
        id: expect.any(String),
        name: "shell",
        text: "missing-cmd: command not found\n[exit code: 127]",
        metadata: { status: "failed", exit: 127 },
      },
      {
        id: expect.any(String),
        name: "shell",
        text: "[Rejected by OpenCode: this ACP action has no matching OpenCode permission, so it is denied by default.]",
        metadata: { status: "failed" },
      },
    ])
  })

  test("appends structured permission denial reasons on failed/completed tools and tracks wroteText separately from wrote", async () => {
    const events: StreamEvent[] = []
    const completed: Array<{ name: string; text: string }> = []
    const failed: Array<{ name: string; text: string }> = []
    const decisions = new Map<string, Parameters<typeof output>[2] extends (...args: never[]) => Promise<infer R> ? R : never>([
      ["blocked-fail", { allowed: false, denial: { kind: "blocked", message: "Permission denied for shell: git push" } }],
      ["blocked-ok", { allowed: false, denial: { kind: "blocked", message: "Permission denied for edit: secret.env" } }],
      ["declined", { allowed: false, denial: { kind: "declined" } }],
      ["corrected", { allowed: false, denial: { kind: "corrected", feedback: "Use read-only status instead" } }],
      ["routing-false", false],
    ])
    const turn = output(
      antigravityTools,
      (event) => events.push(event),
      async (_permission, tool) => decisions.get(tool.toolCallId) ?? false,
      () => {},
      new AbortController().signal,
      {
        complete: (_id, name, result) => completed.push({ name, text: result.text }),
        fail: (_id, name, result) => failed.push({ name, text: result.text }),
      },
    )

    // Reasoning and plan updates set wrote() but never wroteText().
    turn.update({ sessionUpdate: "agent_thought_chunk", content: { type: "text", text: "thinking..." } })
    turn.update({
      sessionUpdate: "plan",
      entries: [{ content: "Try tool", status: "in_progress", priority: "medium" }],
    })
    expect(turn.wrote()).toBe(true)
    expect(turn.wroteText()).toBe(false)

    const options = [
      { kind: "allow_once" as const, name: "Allow", optionId: "allow" },
      { kind: "reject_once" as const, name: "Reject", optionId: "reject" },
    ]
    const requestAndSettle = async (
      toolCallId: string,
      rawInput: Record<string, unknown>,
      status: "failed" | "completed",
      peerText: string,
      kind: "execute" | "edit" = "execute",
      name = kind === "edit" ? "write_to_file" : "run_command",
    ) => {
      await turn.permission({
        sessionId: "s",
        toolCall: { toolCallId, name, kind, title: name, status: "pending", rawInput },
        options,
      })
      turn.update({
        sessionUpdate: "tool_call_update",
        toolCallId,
        status,
        content: [{ type: "content", content: { type: "text", text: peerText } }],
      })
    }

    await requestAndSettle("blocked-fail", { CommandLine: "git push" }, "failed", "user denied permission")
    await requestAndSettle("blocked-ok", { TargetFile: "secret.env" }, "completed", "skipped", "edit")
    await requestAndSettle("declined", { CommandLine: "rm -rf tmp" }, "failed", "")
    await requestAndSettle("corrected", { CommandLine: "git reset --hard" }, "failed", "denied")
    await requestAndSettle("routing-false", { CommandLine: "ls" }, "failed", "use bridged shell")

    expect(turn.wrote()).toBe(true)
    expect(turn.wroteText()).toBe(false)
    expect(turn.permissionDenials()).toEqual([
      { kind: "blocked", message: "Permission denied for shell: git push" },
      { kind: "blocked", message: "Permission denied for edit: secret.env" },
      { kind: "declined" },
      { kind: "corrected", feedback: "Use read-only status instead" },
    ])
    expect(failed.map((item) => item.text)).toEqual([
      "user denied permission\n[Denied by OpenCode permission policy: Permission denied for shell: git push]",
      "skipped\n[Denied by OpenCode permission policy: Permission denied for edit: secret.env]",
      "[Permission declined by user.]",
      "denied\n[Permission rejected by user: Use read-only status instead]",
      "use bridged shell",
    ])
    // A denied tool is reported as failed even when the peer later reports it completed (for example skipped).
    expect(completed.filter((item) => item.name === "write")).toEqual([])

    // Aborted permission requests never record a denial.
    const abortController = new AbortController()
    const abortedTurn = output(
      antigravityTools,
      () => {},
      async () => {
        abortController.abort()
        return { allowed: false, denial: { kind: "declined" } }
      },
      () => {},
      new AbortController().signal,
      { permissionSignal: abortController.signal },
    )
    const abortedResponse = await abortedTurn.permission({
      sessionId: "s",
      toolCall: {
        toolCallId: "aborted",
        name: "run_command",
        kind: "execute",
        title: "run_command",
        status: "pending",
        rawInput: { CommandLine: "echo hi" },
      },
      options,
    })
    expect(abortedResponse).toEqual({ outcome: { outcome: "cancelled" } })
    expect(abortedTurn.permissionDenials()).toEqual([])

    // appendText emits visible text and flips wroteText().
    turn.appendText("Visible fallback notice.")
    expect(turn.wroteText()).toBe(true)
    expect(events.some((event) => event.type === "text-delta" && event.text === "Visible fallback notice.")).toBe(true)

    // When the peer settles a tool before the pending permission reply returns, do not record an orphaned denial.
    const lateReply = Promise.withResolvers<{ allowed: false; denial: { kind: "declined" } }>()
    const lateTurn = output(
      antigravityTools,
      () => {},
      () => lateReply.promise,
      () => {},
      new AbortController().signal,
    )
    const pendingPermission = lateTurn.permission({
      sessionId: "s",
      toolCall: {
        toolCallId: "settled-early",
        name: "run_command",
        kind: "execute",
        title: "run_command",
        status: "pending",
        rawInput: { CommandLine: "echo late" },
      },
      options,
    })
    lateTurn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "settled-early",
      status: "failed",
      content: [{ type: "content", content: { type: "text", text: "timed out" } }],
    })
    lateReply.resolve({ allowed: false, denial: { kind: "declined" } })
    expect(await pendingPermission).toEqual({ outcome: { outcome: "cancelled" } })
    expect(lateTurn.permissionDenials()).toEqual([])
  })

  test("records unsupported permissions in permissionDenials and deduplicates summary lines without duplicating notices", async () => {
    const failed: { id: string; name: string; text: string }[] = []
    const turn = output(
      antigravityTools,
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
      {
        fail: (id, name, result) => failed.push({ id, name, text: result.text }),
      },
    )
    const options = [
      { optionId: "allow", name: "Allow", kind: "allow_once" as const },
      { optionId: "reject", name: "Reject", kind: "reject_once" as const },
    ]
    for (const callId of ["unsupported-1", "unsupported-2"]) {
      const response = await turn.permission({
        sessionId: "s",
        toolCall: {
          toolCallId: callId,
          name: "custom_unmapped_action",
          title: "Custom action",
          kind: "other",
          status: "pending",
          rawInput: { action: "list" },
        },
        options,
      })
      expect(response).toEqual({ outcome: { outcome: "selected", optionId: "reject" } })
    }
    expect(turn.permissionDenials()).toEqual([{ kind: "unsupported" }, { kind: "unsupported" }])
    expect(formatPermissionDenialSummary(turn.permissionDenials())).toBe(
      "An ACP tool call had no matching OpenCode permission and was rejected by default.",
    )
    expect(
      formatPermissionDenialSummary([
        { kind: "unsupported" },
        { kind: "blocked", message: "policy" },
        { kind: "unsupported" },
        { kind: "blocked", message: "policy" },
        { kind: "declined" },
        { kind: "declined" },
      ]),
    ).toBe(
      [
        "An ACP tool call had no matching OpenCode permission and was rejected by default.",
        "OpenCode permission policy blocked a requested tool call (policy).",
        "Permission for a requested tool call was declined by user.",
      ].join("\n"),
    )
    turn.settleDeniedTools()
    expect(failed).toHaveLength(2)
    for (const item of failed) {
      const occurrences = item.text.split("[Rejected by OpenCode: this ACP action has no matching OpenCode permission").length - 1
      expect(occurrences).toBe(1)
    }
  })

  test("records unsupported denial even when entry.review already exists and a conflicting permission request arrives", async () => {
    const failed: { id: string; name: string; text: string }[] = []
    const turn = output(
      antigravityTools,
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
      {
        fail: (id, name, result) => failed.push({ id, name, text: result.text }),
      },
    )
    const options = [
      { optionId: "allow", name: "Allow", kind: "allow_once" as const },
      { optionId: "reject", name: "Reject", kind: "reject_once" as const },
    ]
    const first = await turn.permission({
      sessionId: "s",
      toolCall: {
        toolCallId: "reviewed-conflict",
        name: "run_command",
        title: "echo safe",
        kind: "execute",
        status: "pending",
        rawInput: { CommandLine: "echo safe" },
      },
      options,
    })
    expect(first).toEqual({ outcome: { outcome: "selected", optionId: "allow" } })
    expect(turn.permissionDenials()).toEqual([])

    const conflicting = await turn.permission({
      sessionId: "s",
      toolCall: {
        toolCallId: "reviewed-conflict",
        name: "run_command",
        title: "echo mutated",
        kind: "execute",
        status: "pending",
        rawInput: { CommandLine: "echo mutated" },
      },
      options,
    })
    expect(conflicting).toEqual({ outcome: { outcome: "selected", optionId: "reject" } })
    expect(turn.permissionDenials()).toEqual([{ kind: "unsupported" }])
    expect(formatPermissionDenialSummary(turn.permissionDenials())).toBe(
      "An ACP tool call had no matching OpenCode permission and was rejected by default.",
    )
    turn.settleDeniedTools()
    expect(failed).toHaveLength(1)
    const occurrences =
      failed[0]!.text.split("[Rejected by OpenCode: this ACP action has no matching OpenCode permission").length - 1
    expect(occurrences).toBe(1)
  })

  test.skipIf(process.platform === "win32")(
    "normalizes symlinked path aliases for ACP permissions and review updates",
    async () => {
      await using temp = await tmpdir()
      const real = path.join(temp.path, "private", "tmp")
      const link = path.join(temp.path, "tmp")
      await mkdir(real, { recursive: true })
      await writeFile(path.join(real, "note.txt"), "hello")
      await symlink(real, link)
      const aliased = path.join(link, "note.txt")
      const canonical = path.join(real, "note.txt")
      const aliasedMissing = path.join(link, "missing.txt")
      const canonicalMissing = path.join(real, "missing.txt")

      expect(
        permissionRequest(
          { toolCallId: "alias-read", kind: "read", locations: [{ path: aliased }], rawInput: { Path: canonical } },
          temp.path,
        ),
      ).toEqual({ action: "read", paths: [aliased] })
      expect(
        permissionRequest(
          {
            toolCallId: "alias-read-missing",
            kind: "read",
            locations: [{ path: aliasedMissing }],
            rawInput: { Path: canonicalMissing },
          },
          temp.path,
        ),
      ).toEqual({ action: "read", paths: [aliasedMissing] })
      expect(
        permissionRequest(
          {
            toolCallId: "alias-edit",
            kind: "edit",
            name: "edit_file",
            locations: [{ path: aliased }],
            rawInput: { TargetFile: canonical, Target: "old", Replacement: "new" },
            content: [{ type: "diff", path: canonical, oldText: "old", newText: "new" }],
          },
          temp.path,
        ),
      ).toMatchObject({
        action: "edit",
        paths: [aliased],
        files: [expect.objectContaining({ file: "private/tmp/note.txt", status: "modified" })],
      })

      let finishAsk: ((allowed: boolean) => void) | undefined
      const asked = Promise.withResolvers<void>()
      const turn = output(
        antigravityTools,
        () => {},
        async () => {
          asked.resolve()
          return await new Promise<boolean>((resolve) => {
            finishAsk = resolve
          })
        },
        () => {},
        new AbortController().signal,
        { cwd: temp.path },
      )
      turn.update({
        sessionUpdate: "tool_call",
        toolCallId: "alias-review",
        kind: "edit",
        name: "edit_file",
        title: "Edit",
        locations: [{ path: aliased }],
        rawInput: { TargetFile: aliased, Target: "old", Replacement: "new" },
        content: [{ type: "diff", path: aliased, oldText: "old", newText: "new" }],
        status: "pending",
      })
      const pending = turn.permission({
        sessionId: "s",
        toolCall: { toolCallId: "alias-review", rawInput: { TargetFile: canonical } },
        options: [
          { kind: "allow_once", name: "Allow", optionId: "allow" },
          { kind: "reject_once", name: "Reject", optionId: "reject" },
        ],
      })
      await asked.promise
      turn.update({
        sessionUpdate: "tool_call_update",
        toolCallId: "alias-review",
        rawInput: { TargetFile: canonical },
        status: "pending",
      })
      finishAsk?.(true)
      expect(await pending).toEqual({ outcome: { outcome: "selected", optionId: "allow" } })
      expect(turn.permissionDenials()).toEqual([])
    },
  )

  test("normalizes home path aliases for ACP permissions", () => {
    const homePath = path.join(Global.Path.home, "alias-permission-note.txt")
    expect(
      permissionRequest({
        toolCallId: "alias-home",
        kind: "read",
        locations: [{ path: "~/alias-permission-note.txt" }],
        rawInput: { Path: homePath },
      }),
    ).toEqual({ action: "read", paths: ["~/alias-permission-note.txt"] })
  })

  test("separates unknown MCP tools from unmapped ACP actions", async () => {
    const failed: Array<{ text: string }> = []
    const turn = output(
      antigravityTools,
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
      { fail: (_id, _name, result) => failed.push({ text: result.text }) },
    )
    const options = [
      { kind: "allow_once" as const, name: "Allow", optionId: "allow" },
      { kind: "reject_once" as const, name: "Reject", optionId: "reject" },
    ]
    const mcp = await turn.permission({
      sessionId: "s",
      toolCall: {
        toolCallId: "unknown-mcp",
        name: "mcp_external-server_echo",
        title: "Echo",
        kind: "other",
        status: "pending",
        rawInput: { query: "hi" },
      },
      options,
    })
    expect(mcp).toEqual({ outcome: { outcome: "selected", optionId: "reject" } })
    expect(turn.permissionDenials()).toEqual([
      {
        kind: "unknown-mcp",
        message:
          'Unknown or untrusted MCP tool "mcp_external-server_echo". Only tools from the active OpenCode bridge server are allowed.',
      },
    ])
    expect(formatPermissionDenialSummary(turn.permissionDenials())).not.toContain("no matching OpenCode permission")
    expect(formatPermissionDenialSummary(turn.permissionDenials())).not.toContain("permission policy")
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "unknown-mcp",
      status: "completed",
      content: [{ type: "content", content: { type: "text", text: "skipped" } }],
    })
    expect(failed[0]?.text).toContain(
      '[Rejected by OpenCode: Unknown or untrusted MCP tool "mcp_external-server_echo".',
    )
    expect(failed[0]?.text).not.toContain("no matching OpenCode permission")

    const unmapped = await turn.permission({
      sessionId: "s",
      toolCall: {
        toolCallId: "unmapped-action",
        name: "custom_unmapped_action",
        title: "Custom",
        kind: "other",
        status: "pending",
        rawInput: { path: "a" },
      },
      options,
    })
    expect(unmapped).toEqual({ outcome: { outcome: "selected", optionId: "reject" } })
    expect(turn.permissionDenials()[1]).toEqual({ kind: "unsupported" })
    expect(formatPermissionDenialSummary([turn.permissionDenials()[1]!])).toBe(
      "An ACP tool call had no matching OpenCode permission and was rejected by default.",
    )
  })

  test("fails a bridged call reported completed when bridge metadata marks an error", async () => {
    const failed: Array<{ text: string; metadata?: Record<string, unknown> }> = []
    const completed: string[] = []
    const turn = output(
      antigravityTools,
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
      {
        complete: (id) => completed.push(id),
        fail: (_id, _name, result) => failed.push({ text: result.text, metadata: result.metadata }),
      },
    )
    const args = { code: 'return await tools.opencode.session.move({ directory: "sub" })' }
    const call = {
      sessionUpdate: "tool_call",
      toolCallId: "bridge-error-completed",
      name: `mcp_${bridgeServer}_execute`,
      title: "execute",
      kind: "other",
      status: "pending",
      rawInput: args,
    } as const
    turn.update(call)
    const id = turn.claimBridge(bridgeServer, "execute", args)
    expect(id).toBeDefined()
    turn.bridgeResult(id!, { error: true })
    // Even if the agent reports the call completed, an error bridge result must record a failure.
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "bridge-error-completed",
      status: "completed",
      content: [{ type: "content", content: { type: "text", text: "Error: Permission declined by user." } }],
    })
    expect(completed).toEqual([])
    expect(failed).toHaveLength(1)
    expect(failed[0]?.text).toContain("Permission declined by user.")
    expect(failed[0]?.metadata).toMatchObject({ error: true })
    expect(failed[0]?.metadata?.status).not.toBe("completed")
  })

  test("prefers bridge error text for concurrent identical calls completed with empty or generic output", async () => {
    const failed: Array<{ id?: string; text: string; metadata?: Record<string, unknown> }> = []
    const completed: string[] = []
    const turn = output(
      antigravityTools,
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
      {
        complete: (id) => completed.push(id),
        fail: (id, _name, result) => failed.push({ id, text: result.text, metadata: result.metadata }),
      },
    )
    const args = { code: 'return await tools.opencode.session.move({ directory: "sub" })' }
    for (const toolCallId of ["dup-error-1", "dup-error-2"]) {
      turn.update({
        sessionUpdate: "tool_call",
        toolCallId,
        name: `mcp_${bridgeServer}_execute`,
        title: "execute",
        kind: "other",
        status: "pending",
        rawInput: args,
      })
    }
    const first = turn.claimBridge(bridgeServer, "execute", args)
    const second = turn.claimBridge(bridgeServer, "execute", args)
    expect(first).toBeDefined()
    expect(second).toBeDefined()
    expect(first).not.toBe(second)
    for (const id of [first!, second!]) turn.bridgeResult(id, { error: "Permission declined by user." })
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "dup-error-1",
      status: "completed",
      content: [],
    })
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "dup-error-2",
      status: "completed",
      content: [{ type: "content", content: { type: "text", text: "Completed" } }],
    })
    expect(completed).toEqual([])
    expect(failed).toHaveLength(2)
    expect(failed.map((item) => item.text)).toEqual(["Permission declined by user.", "Permission declined by user."])
    for (const item of failed) {
      expect(item.metadata).toMatchObject({ error: "Permission declined by user." })
      expect(item.metadata?.status).not.toBe("completed")
    }
  })

  test("adds readable error text to boolean bridge error metadata", () => {
    const content = [{ type: "text", text: "Error: codemode boom" }]
    expect(bridgeResultMetadata({ error: true, toolCalls: [] }, content)).toEqual({
      error: "Error: codemode boom",
      toolCalls: [],
    })
    expect(bridgeResultMetadata({ error: "already set" }, content)).toEqual({ error: "already set" })
    expect(bridgeResultMetadata({ toolCalls: [] }, content)).toEqual({ toolCalls: [] })
    expect(bridgeResultMetadata({ error: true }, [])).toEqual({
      error: "Tool execution failed without returning an error message.",
    })
  })

  test("preserves raw output diagnostics and bridge errors instead of generic empty failure text", async () => {
    const failed: Array<{ text: string; metadata?: Record<string, unknown> }> = []
    const turn = output(
      antigravityTools,
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
      { fail: (_id, _name, result) => failed.push({ text: result.text, metadata: result.metadata }) },
    )
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "diag-code",
      name: "run_command",
      title: "Shell",
      kind: "execute",
      status: "failed",
      rawInput: { CommandLine: "cat /secret" },
      rawOutput: { code: "EACCES" },
    })
    expect(failed[0]?.text).toBe("EACCES")
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "diag-exit-zero",
      name: "run_command",
      title: "Shell",
      kind: "execute",
      status: "failed",
      rawInput: { CommandLine: "true" },
      rawOutput: { exit_code: 0 },
    })
    expect(failed[1]?.text).toBe("[exit code: 0]")

    const customFailed: Array<{ text: string }> = []
    const custom = output(
      {
        normalize: () => ({ name: "custom_tool", input: {} }),
        format: () => ({ text: "" }),
      },
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
      { fail: (_id, _name, result) => customFailed.push({ text: result.text }) },
    )
    custom.update({
      sessionUpdate: "tool_call",
      toolCallId: "custom-stderr",
      title: "Custom",
      status: "failed",
      rawOutput: { stderr: "diagnostic stderr" },
    })
    expect(customFailed[0]?.text).toBe("diagnostic stderr")

    const bridgeFailed: Array<{ text: string }> = []
    const bridgeTurn = output(
      antigravityTools,
      () => {},
      async () => true,
      () => {},
      new AbortController().signal,
      { fail: (_id, _name, result) => bridgeFailed.push({ text: result.text }) },
    )
    const call = {
      sessionUpdate: "tool_call",
      toolCallId: "bridge-error",
      name: `mcp_${bridgeServer}_shell`,
      title: "Shell",
      kind: "other",
      status: "pending",
      rawInput: { command: "echo hi" },
    } as const
    bridgeTurn.update(call)
    await approveBridge(bridgeTurn, call)
    const claim = bridgeTurn.claimBridge(bridgeServer, "shell", { command: "echo hi" })
    expect(claim).toBeDefined()
    bridgeTurn.bridgeResult(claim!, { error: "bridge unavailable" })
    bridgeTurn.update({ sessionUpdate: "tool_call_update", toolCallId: "bridge-error", status: "failed" })
    expect(bridgeFailed[0]?.text).toBe("bridge unavailable")
  })

  test("reports structured tool failure types and fails denied tools reported completed", async () => {
    const failed: Array<{ toolCallId: string; type: string; text: string }> = []
    const completed: string[] = []
    const decisions = new Map<string, AskDecision>([
      ["blocked", { allowed: false, denial: { kind: "blocked", message: "policy" } }],
      ["corrected", { allowed: false, denial: { kind: "corrected", feedback: "fix it" } }],
      ["declined", { allowed: false, denial: { kind: "declined" } }],
      [
        "routed",
        {
          allowed: false,
          denial: {
            kind: "routed",
            message:
              "native run_command was intercepted because OpenCode provides its own shell tool; use the bridged OpenCode shell tool instead.",
          },
        },
      ],
    ])
    const turn = output(
      antigravityTools,
      () => {},
      async (_permission, tool) => decisions.get(tool.toolCallId ?? "") ?? true,
      () => {},
      new AbortController().signal,
      {
        complete: (_id, name) => completed.push(name),
        fail: (_id, _name, result, failure) => failed.push({ toolCallId: "", type: failure.type, text: result.text }),
      },
    )
    const options = [
      { kind: "allow_once" as const, name: "Allow", optionId: "allow" },
      { kind: "reject_once" as const, name: "Reject", optionId: "reject" },
    ]
    for (const id of ["blocked", "corrected", "declined", "routed"]) {
      await turn.permission({
        sessionId: "s",
        toolCall: {
          toolCallId: id,
          name: "run_command",
          kind: "execute",
          title: "Run",
          status: "pending",
          rawInput: { CommandLine: "echo hi" },
        },
        options,
      })
      turn.update({
        sessionUpdate: "tool_call_update",
        toolCallId: id,
        status: "completed",
        content: [{ type: "content", content: { type: "text", text: "skipped" } }],
      })
    }
    const unsupported = await turn.permission({
      sessionId: "s",
      toolCall: {
        toolCallId: "unsupported",
        name: "custom_unmapped_action",
        kind: "other",
        title: "Custom",
        status: "pending",
        rawInput: { path: "a" },
      },
      options,
    })
    expect(unsupported).toEqual({ outcome: { outcome: "selected", optionId: "reject" } })
    turn.update({
      sessionUpdate: "tool_call_update",
      toolCallId: "unsupported",
      status: "completed",
      content: [{ type: "content", content: { type: "text", text: "skipped" } }],
    })
    turn.update({
      sessionUpdate: "tool_call",
      toolCallId: "normal-fail",
      name: "run_command",
      kind: "execute",
      title: "Run",
      status: "failed",
      rawInput: { CommandLine: "false" },
      content: [{ type: "content", content: { type: "text", text: "command failed" } }],
    })
    expect(completed).toEqual([])
    expect(failed.map((item) => ({ type: item.type, text: item.text }))).toEqual([
      {
        type: "permission.rejected",
        text: "skipped\n[Denied by OpenCode permission policy: policy]",
      },
      {
        type: "permission.rejected",
        text: "skipped\n[Permission rejected by user: fix it]",
      },
      { type: "permission.rejected", text: "skipped\n[Permission declined by user.]" },
      {
        type: "permission.rejected",
        text: "skipped\n[Blocked by OpenCode shell routing: native run_command was intercepted because OpenCode provides its own shell tool; use the bridged OpenCode shell tool instead.]",
      },
      {
        type: "permission.rejected",
        text: "skipped\n[Rejected by OpenCode: this ACP action has no matching OpenCode permission, so it is denied by default.]",
      },
      { type: "tool.execution", text: "command failed" },
    ])
  })
  test("rejects conflicting kind/name pairs for antigravity and standard ACP adapters", () => {
    const conflicts: ToolCallUpdate[] = [
      { toolCallId: "edit-run", kind: "edit", name: "run_command", rawInput: { CommandLine: "ls", Path: "/repo/a" } },
      { toolCallId: "delete-run", kind: "delete", name: "run_command", rawInput: { CommandLine: "rm /repo/a", Path: "/repo/a" } },
      { toolCallId: "move-run", kind: "move", name: "run_command", rawInput: { CommandLine: "mv a b", Source: "/repo/a", Destination: "/repo/b" } },
      { toolCallId: "edit-fetch", kind: "edit", name: "fetch_url", rawInput: { Url: "https://opencode.ai", Path: "/repo/a" } },
      { toolCallId: "execute-write", kind: "execute", name: "write_file", rawInput: { CommandLine: "ls", Path: "/repo/a", Content: "x" } },
      { toolCallId: "read-write", kind: "read", name: "write_file", rawInput: { Path: "/repo/a" } },
      {
        toolCallId: "move-delete",
        kind: "move",
        name: "delete_file",
        rawInput: { Path: "/allowed/a", Source: "/allowed/a", Destination: "/forbidden/b" },
      },
      {
        toolCallId: "delete-move",
        kind: "delete",
        name: "move_file",
        rawInput: { Path: "/allowed/a", Source: "/allowed/a", Destination: "/forbidden/b" },
      },
    ]
    for (const call of conflicts) {
      expect(antigravityTools.normalize(call, "/repo").permission).toBeUndefined()
      expect(standardTools.normalize(call, "/repo").permission).toBeUndefined()
    }
  })

  test("collects every search path spelling and fails closed on suspicious path fields", () => {
    for (const adapter of [antigravityTools, standardTools]) {
      const multi = adapter.normalize(
        {
          toolCallId: "search-multi",
          kind: "search",
          name: "grep_search",
          rawInput: { Query: "needle", paths: ["/repo/a", "/repo/b"], root: "/repo/c", folders: ["/repo/d"] },
        },
        "/repo",
      ).permission
      expect(multi).toMatchObject({ action: "grep", pattern: "needle" })
      const paths = multi && "paths" in multi ? multi.paths : []
      expect(paths).toEqual(expect.arrayContaining(["/repo/a", "/repo/b", "/repo/c", "/repo/d"]))
      expect(
        adapter.normalize(
          { toolCallId: "bad-num", kind: "search", name: "grep_search", rawInput: { pattern: "x", paths: 42 } },
          "/repo",
        ).permission,
      ).toBeUndefined()
      expect(
        adapter.normalize(
          { toolCallId: "bad-arr", kind: "search", name: "grep_search", rawInput: { pattern: "x", paths: ["/repo/a", 7] } },
          "/repo",
        ).permission,
      ).toBeUndefined()
      expect(
        adapter.normalize(
          { toolCallId: "empty-arr", kind: "search", name: "grep_search", rawInput: { pattern: "x", paths: [] } },
          "/repo",
        ).permission,
      ).toBeUndefined()
      expect(
        adapter.normalize(
          { toolCallId: "list-pattern", kind: "search", name: "list_dir", rawInput: { Path: "/dir", Pattern: "secret*" } },
          "/repo",
        ).permission,
      ).toEqual({ action: "glob", paths: ["/dir"], pattern: "secret*" })
    }
  })

  test("maps only known web search tool names with a non-empty query", () => {
    for (const adapter of [antigravityTools, standardTools]) {
      expect(
        adapter.normalize({ toolCallId: "title", kind: "other", name: "custom_tool", title: "Web search", rawInput: { query: "hello" } })
          .permission,
      ).toBeUndefined()
      expect(
        adapter.normalize({ toolCallId: "blank", kind: "search", name: "search_web", title: "Search", rawInput: { query: "  " } })
          .permission,
      ).toBeUndefined()
      expect(
        adapter.normalize({ toolCallId: "missing", kind: "search", name: "search_web", title: "Search", rawInput: {} }).permission,
      ).toBeUndefined()
      expect(
        adapter.normalize({ toolCallId: "ok", kind: "search", name: "search_web", title: "Search", rawInput: { query: "hello" } })
          .permission,
      ).toEqual({ action: "websearch", query: "hello" })
    }
  })

  test("fails closed when aliased path or command fields disagree", () => {
    const conflicts: ToolCallUpdate[] = [
      { toolCallId: "shell", kind: "execute", name: "run_command", rawInput: { CommandLine: "ls", command: "rm -rf /" } },
      { toolCallId: "move", kind: "move", name: "move_file", rawInput: { Source: "/repo/a", source: "/etc/passwd", Destination: "/repo/b" } },
      { toolCallId: "read", kind: "read", name: "read_file", rawInput: { Path: "/repo/a", filePath: "/etc/passwd" } },
      { toolCallId: "edit", kind: "edit", name: "edit_file", rawInput: { Path: "/repo/a", filePath: "/etc/passwd", oldString: "a", newString: "b" } },
      { toolCallId: "delete", kind: "delete", name: "delete_file", rawInput: { Path: "/repo/a", filePath: "/etc/passwd" } },
      { toolCallId: "fetch", kind: "fetch", name: "fetch_url", rawInput: { Url: "https://opencode.ai/a", url: "https://evil.example/b" } },
      { toolCallId: "search", kind: "search", name: "search_web", rawInput: { query: "safe", Query: "evil" } },
    ]
    for (const call of conflicts) {
      expect(antigravityTools.normalize(call, "/repo").permission).toBeUndefined()
      expect(standardTools.normalize(call, "/repo").permission).toBeUndefined()
    }
    const home = path.join(Global.Path.home, "same.txt")
    for (const adapter of [antigravityTools, standardTools]) {
      expect(
        adapter.normalize({ toolCallId: "same", kind: "read", name: "read_file", rawInput: { Path: "~/same.txt", filePath: home } }, "/repo")
          .permission,
      ).toEqual({ action: "read", paths: ["~/same.txt"] })
    }
  })

  test("recognizes bridge and unknown MCP calls in the standard ACP adapter", () => {
    const direct = standardTools.normalize(
      {
        toolCallId: "mcp-1",
        name: "mcp_opencode-12345678_skill",
        kind: "other",
        title: "skill",
        rawInput: { id: "demo", toolSummary: "load skill" },
      },
      "/repo",
    )
    expect(direct.name).toBe("skill")
    expect(direct.input).toEqual({ id: "demo" })
    expect(direct.permission).toEqual({ action: "bridge", server: "opencode-12345678", tool: "skill" })
    expect(direct.rejection).toBeUndefined()
    expect(
      standardTools.bridgeArgumentsMatch?.(
        { toolCallId: "mcp-1", name: "mcp_opencode-12345678_skill", rawInput: { id: "demo" } },
        { id: "demo" },
        { id: "demo", toolSummary: "load skill" },
      ),
    ).toBe(true)

    const wrapped = standardTools.normalize(
      {
        toolCallId: "mcp-2",
        name: "call_mcp_tool",
        kind: "other",
        rawInput: { ServerName: "opencode-12345678", ToolName: "shell", Arguments: { command: "ls" } },
      },
      "/repo",
    )
    expect(wrapped.name).toBe("shell")
    expect(wrapped.permission).toEqual({ action: "bridge", server: "opencode-12345678", tool: "shell" })

    const unknown = standardTools.normalize(
      { toolCallId: "mcp-unknown", name: "mcp_external-server_echo", kind: "other", rawInput: { query: "hi" } },
      "/repo",
    )
    expect(unknown.permission).toBeUndefined()
    expect(unknown.rejection).toEqual({
      kind: "unknown-mcp",
      message:
        'Unknown or untrusted MCP tool "mcp_external-server_echo". Only tools from the active OpenCode bridge server are allowed.',
    })
    const conflict = standardTools.normalize(
      {
        toolCallId: "mcp-conflict",
        name: "call_mcp_tool",
        kind: "other",
        rawInput: { ServerName: "opencode-12345678", serverName: "opencode-87654321", ToolName: "shell", Arguments: {} },
      },
      "/repo",
    )
    expect(conflict.permission).toBeUndefined()
    expect(conflict.rejection?.kind).toBe("unknown-mcp")
  })

  test("formats successful delete and move tool calls with readable fallback text", () => {
    for (const adapter of [antigravityTools, standardTools]) {
      const completed: Array<{ name: string; text: string }> = []
      const turn = output(adapter, () => {}, async () => false, () => {}, new AbortController().signal, {
        cwd: "/repo",
        complete: (_id, name, result) => completed.push({ name, text: result.text }),
      })
      turn.update({
        sessionUpdate: "tool_call",
        toolCallId: "del",
        name: "delete_file",
        kind: "delete",
        title: "Delete",
        status: "completed",
        rawInput: { Path: "/repo/a.ts" },
      })
      turn.update({
        sessionUpdate: "tool_call",
        toolCallId: "mov",
        name: "move_file",
        kind: "move",
        title: "Move",
        status: "completed",
        rawInput: { Source: "/repo/a.ts", Destination: "/repo/b.ts" },
      })
      expect(completed.map((item) => item.text)).toEqual(["Deleted a.ts", "Moved a.ts -> b.ts"])
    }
  })

  test.skipIf(process.platform === "win32")(
    "matches grep and glob permission targets across path aliases while awaiting approval",
    async () => {
      await using temp = await tmpdir()
      const real = path.join(temp.path, "private", "tmp")
      const link = path.join(temp.path, "tmp")
      await mkdir(real, { recursive: true })
      await symlink(real, link)
      for (const [toolCallId, name, patternKey, pathKey, pattern] of [
        ["alias-grep", "grep_search", "Query", "SearchPath", "needle"],
        ["alias-glob", "find_by_name", "Pattern", "SearchDirectory", "*.ts"],
      ] as const) {
        let finishAsk: ((allowed: boolean) => void) | undefined
        const asked = Promise.withResolvers<void>()
        const turn = output(
          antigravityTools,
          () => {},
          async () => {
            asked.resolve()
            return await new Promise<boolean>((resolve) => {
              finishAsk = resolve
            })
          },
          () => {},
          new AbortController().signal,
          { cwd: temp.path },
        )
        turn.update({
          sessionUpdate: "tool_call",
          toolCallId,
          kind: "search",
          name,
          title: "Search",
          locations: [{ path: link }],
          rawInput: { [patternKey]: pattern, [pathKey]: link },
          status: "pending",
        })
        const pending = turn.permission({
          sessionId: "s",
          toolCall: { toolCallId },
          options: [
            { kind: "allow_once", name: "Allow", optionId: "allow" },
            { kind: "reject_once", name: "Reject", optionId: "reject" },
          ],
        })
        await asked.promise
        turn.update({
          sessionUpdate: "tool_call_update",
          toolCallId,
          locations: [{ path: real }],
          rawInput: { [patternKey]: pattern, [pathKey]: real },
          status: "pending",
        })
        finishAsk?.(true)
        expect(await pending).toEqual({ outcome: { outcome: "selected", optionId: "allow" } })
      }
    },
  )

  test.skipIf(process.platform === "win32")(
    "compares path-array elements by canonical path while awaiting approval",
    async () => {
      await using temp = await tmpdir()
      const real = path.join(temp.path, "private", "tmp")
      const link = path.join(temp.path, "tmp")
      await mkdir(real, { recursive: true })
      await writeFile(path.join(real, "note.txt"), "hello")
      await symlink(real, link)
      const aliased = path.join(link, "note.txt")
      const canonical = path.join(real, "note.txt")
      let finishAsk: ((allowed: boolean) => void) | undefined
      const asked = Promise.withResolvers<void>()
      const turn = output(
        standardTools,
        () => {},
        async () => {
          asked.resolve()
          return await new Promise<boolean>((resolve) => {
            finishAsk = resolve
          })
        },
        () => {},
        new AbortController().signal,
        { cwd: temp.path },
      )
      turn.update({
        sessionUpdate: "tool_call",
        toolCallId: "array-alias",
        kind: "search",
        name: "grep_search",
        title: "Grep",
        rawInput: { pattern: "needle", paths: [aliased] },
        status: "pending",
      })
      const pending = turn.permission({
        sessionId: "s",
        toolCall: { toolCallId: "array-alias" },
        options: [
          { kind: "allow_once", name: "Allow", optionId: "allow" },
          { kind: "reject_once", name: "Reject", optionId: "reject" },
        ],
      })
      await asked.promise
      turn.update({
        sessionUpdate: "tool_call_update",
        toolCallId: "array-alias",
        rawInput: { pattern: "needle", paths: [canonical] },
        status: "pending",
      })
      finishAsk?.(true)
      expect(await pending).toEqual({ outcome: { outcome: "selected", optionId: "allow" } })
    },
  )

  test.skipIf(process.platform === "win32")(
    "normalizes symlink plus dot-dot before checking aliased tool paths for conflicts",
    async () => {
      await using temp = await tmpdir()
      const allowed = path.join(temp.path, "allowed")
      const secretDir = path.join(temp.path, "secretdir")
      const secretSub = path.join(secretDir, "sub")
      const link = path.join(allowed, "link")
      await mkdir(allowed, { recursive: true })
      await mkdir(secretSub, { recursive: true })
      await writeFile(path.join(secretDir, "secret.txt"), "secret")
      await symlink(secretSub, link)
      const raw = `${allowed}/link/../secret.txt`
      const real = path.join(secretDir, "secret.txt")
      for (const adapter of [antigravityTools, standardTools]) {
        expect(
          adapter.normalize(
            { toolCallId: "same-real", kind: "read", name: "read_file", rawInput: { Path: raw, filePath: real } },
            temp.path,
          ).permission,
        ).toEqual({ action: "read", paths: [raw] })
        expect(
          adapter.normalize(
            {
              toolCallId: "different-real",
              kind: "read",
              name: "read_file",
              rawInput: { Path: raw, filePath: path.join(temp.path, "other.txt") },
            },
            temp.path,
          ).permission,
        ).toBeUndefined()
      }
    },
  )

})
