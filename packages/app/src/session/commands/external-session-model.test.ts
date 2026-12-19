import { expect, test } from "bun:test"
import {
  ClientError,
  OpenCode,
  type AcpExternalSessionList,
  type ForbiddenError,
  type InvalidRequestError,
  type LocationNotFoundError,
  type ProviderNotFoundError,
  type ServiceUnavailableError,
} from "@opencode/client/promise"
import { Data } from "effect"
import { formatServerError } from "../../runtime/server/errors"
import { discover, externalView, transition, visibleRows, type ExternalState } from "./external-session-model"

const first = { id: "a", name: "A", providerID: "one" }

const second = { id: "b", name: "B", providerID: "two" }

const row = { sessionId: "shared-prefix-1", title: "Same", cwd: "/work" }

const page = { supportsList: true, sessions: [row], nextCursor: "next", accountContext: "opaque" }

const errors = Data.taggedEnum<
  InvalidRequestError | ForbiddenError | LocationNotFoundError | ProviderNotFoundError | ServiceUnavailableError
>()

function pending(state: ExternalState) {
  const request = externalView(state).request

  if (!request) throw new Error("Expected a pending request")

  return request
}

function listing() {
  const state = discover("/work")

  return transition(state, { type: "discovered", request: pending(state), backends: [first, second] })
}

function listed(state: ExternalState, data: AcpExternalSessionList = page) {
  return transition(state, { type: "listed", request: pending(state), page: data })
}

async function rejected(state: ExternalState, response: Response, requests?: Request[]) {
  const request = pending(state)

  if (request.type === "backends") throw new Error("Expected an open or list request")

  const acp = OpenCode.make({
    baseUrl: "http://opencode.local",
    fetch: Object.assign(
      async (input: string | URL | Request, init?: RequestInit) => {
        requests?.push(new Request(input, init))

        return response
      },
      { preconnect: () => {} },
    ),
  }).experimental.acp

  const result = request.type === "open" ? acp.open(request.input) : acp.sessions(request.input)

  return result.then(
    () => {
      throw new Error("Expected a rejected request")
    },
    (cause: unknown) => transition(state, { type: "failed", request, cause }),
  )
}

test("deduplicates within and across pages, distinguishes equal titles and searches only loaded rows", () => {
  const start = listed(listing(), { ...page, sessions: [row, row] })
  const next = transition(start, { type: "more" })
  expect(pending(next)).toEqual({
    type: "sessions",
    input: { backend: "a", location: { directory: "/work" }, cursor: "next" },
  })
  const state = listed(next, { ...page, sessions: [row, { ...row, sessionId: "shared-prefix-2" }] })
  const matches = visibleRows(state.page, " SAME ")
  expect(matches).toHaveLength(2)
  expect(matches.map((item) => item.title)).toEqual(["Same", "Same"])
  expect(matches[0]?.displayIdTag).not.toBe(matches[1]?.displayIdTag)
  expect(visibleRows(state.page, "PREFIX-2").map((item) => item.row.sessionId)).toEqual(["shared-prefix-2"])
  expect(externalView(state).request).toBeUndefined()
  expect(state.page.next).toBeUndefined()
  expect(transition(state, { type: "more" })).toBe(state)
})

test("empty pages and empty matches keep pagination available until a cursor cycles", () => {
  const start = listed(listing(), { ...page, sessions: [] })
  expect(visibleRows(start.page, "missing")).toEqual([])
  const next = listed(transition(start, { type: "more" }), { ...page, nextCursor: "other" })
  expect(visibleRows(next.page, "missing")).toEqual([])
  expect(visibleRows(next.page, "")).toHaveLength(1)
  const last = listed(transition(next, { type: "more" }))
  expect(last.page.next).toBeUndefined()
})

test("an account change discards both accounts' pages and restarts without the old cursor", () => {
  const start = transition(listed(listing()), { type: "input", id: "old draft" })
  const restart = listed(transition(start, { type: "more" }), { ...page, accountContext: "new" })
  expect(restart.page.rows).toEqual([])
  expect(restart.manualId).toBe("")
  expect(pending(restart)).toEqual({ type: "sessions", input: { backend: "a", location: { directory: "/work" } } })
  const state = listed(restart, { ...page, accountContext: " new ", sessions: [{ ...row, sessionId: " id " }] })
  expect(state.page.next).toBe("next")
  expect(transition(state, { type: "manual" })).toBe(state)
  const draft = transition(state, { type: "input", id: "new draft" })
  expect(pending(transition(draft, { type: "manual" }))).toMatchObject({
    input: { sessionId: "new draft", accountContext: " new " },
  })
  expect(transition(state, { type: "select", row: start.page.rows[0]! })).toBe(state)
  const opening = transition(state, { type: "select", row: state.page.rows[0]! })
  expect(pending(opening)).toEqual({
    type: "open",
    input: {
      backend: "a",
      location: { directory: "/work" },
      sessionId: " id ",
      title: "Same",
      accountContext: " new ",
    },
  })
})

test("manual-only backends reject blank IDs, preserve opaque IDs and bind the listed account", () => {
  const state = listed(listing(), { supportsList: false, sessions: [], accountContext: "opaque" })
  const blank = transition(state, { type: "input", id: "   " })
  expect(transition(blank, { type: "manual" })).toBe(blank)
  const draft = transition(blank, { type: "input", id: " id " })
  const opening = transition(draft, { type: "manual" })
  expect(pending(opening)).toEqual({
    type: "open",
    input: { backend: "a", sessionId: " id ", accountContext: "opaque", location: { directory: "/work" } },
  })
  expect(transition(opening, { type: "manual" })).toBe(opening)
  const result = transition(opening, { type: "opened", request: pending(opening), id: "local" })
  expect(externalView(result).opened).toBe("local")
})

test("manual open sends the exact ID and account and cannot replay it after a mismatch or refresh", async () => {
  const draft = transition(listed(listing()), { type: "input", id: " id " })
  const opening = transition(draft, { type: "manual" })
  const body = errors.InvalidRequestError({ field: "accountContext", message: "Active account changed" })
  const requests: Request[] = []
  const failed = await rejected(opening, Response.json(body, { status: 400 }), requests)
  expect(requests).toHaveLength(1)
  expect(await requests[0]!.json()).toEqual({ sessionId: " id ", accountContext: "opaque" })
  expect(failed.manualId).toBe("")
  expect(transition(failed, { type: "manual" })).toBe(failed)
  const refreshed = listed(transition(failed, { type: "refresh" }), { ...page, accountContext: "new" })
  expect(transition(refreshed, { type: "manual" })).toBe(refreshed)
  expect(transition(refreshed, { type: "select", row: draft.page.rows[0]! })).toBe(refreshed)
})

test("an invalid session ID preserves the listing and draft for another editable attempt", async () => {
  const start = transition(listed(listing()), { type: "input", id: "missing" })
  const opening = transition(start, { type: "manual" })
  const body = errors.InvalidRequestError({ field: "sessionId", message: "Session not found" })
  const failed = await rejected(opening, Response.json(body, { status: 400 }))

  expect(failed.backend).toBe(start.backend)
  expect(failed.page).toBe(start.page)
  expect(failed.manualId).toBe("missing")
  expect(externalView(failed).editable).toBe(true)
  expect(formatServerError(externalView(failed).error?.cause)).toBe("Session not found")
  expect(pending(transition(failed, { type: "manual" }))).toEqual(pending(opening))
})

test("manual entry survives same-account pagination but not a fresh listing", () => {
  const draft = transition(listed(listing()), { type: "input", id: "draft" })
  const next = listed(transition(draft, { type: "more" }))
  expect(next.manualId).toBe("draft")
  expect(transition(next, { type: "refresh" }).manualId).toBe("")
  expect(transition(next, { type: "backend", backend: second }).manualId).toBe("")
})

test("stale discovery and listing responses cannot replace a newer directory or backend", () => {
  const start = discover("/old")
  const current = transition(start, { type: "location", directory: "/work" })
  expect(pending(current)).toEqual({ type: "backends", location: { directory: "/work" } })
  expect(transition(current, { type: "discovered", request: pending(start), backends: [first] })).toBe(current)
  const initial = listing()
  const switched = transition(initial, { type: "backend", backend: second })
  expect(transition(switched, { type: "listed", request: pending(initial), page })).toBe(switched)
  expect(transition(switched, { type: "failed", request: pending(initial), cause: "late" })).toBe(switched)
  expect(listed(switched).backend).toEqual(second)
})

test("closing or moving while attaching suppresses late navigation", () => {
  const draft = transition(listed(listing()), { type: "input", id: "peer" })
  const state = transition(draft, { type: "manual" })

  for (const next of [
    transition(state, { type: "close" }),
    transition(state, { type: "location", directory: "/new" }),
  ]) {
    expect(transition(next, { type: "opened", request: pending(state), id: "local" })).toBe(next)
    expect(externalView(next).opened).toBeUndefined()
  }
})

test("the first sessions list rediscovers a missing provider once and stops on a second miss", async () => {
  const missing = () =>
    Response.json(errors.ProviderNotFoundError({ providerID: "a", message: "Removed" }), { status: 404 })

  const rediscover = await rejected(listing(), missing())

  expect(rediscover.providerRecovery).toBe("used")
  expect(pending(rediscover)).toEqual({ type: "backends", location: { directory: "/work" } })

  const stale = transition(rediscover, { type: "discovered", request: pending(rediscover), backends: [first] })
  const failed = await rejected(stale, missing())

  expect(failed.providerRecovery).toBe("used")
  expect(externalView(failed).request).toBeUndefined()
  expect(formatServerError(externalView(failed).error?.cause)).toBe("Removed")

  const retry = transition(failed, { type: "refresh" })
  expect(retry.providerRecovery).toBe("available")
  expect(pending(retry)).toEqual({ type: "backends", location: { directory: "/work" } })
})

for (const action of ["open", "more"] as const) {
  const start = transition(listed(listing()), { type: "input", id: "draft" })
  const select = { type: "select", row: start.page.rows[0]! } as const
  const attempt = transition(start, action === "open" ? select : { type: "more" })

  test.each([
    [400, errors.InvalidRequestError({ field: "accountContext", message: "Active account changed" })],
    [403, errors.ForbiddenError({ message: "External ACP session discovery is disabled" })],
    [404, errors.LocationNotFoundError({ location: { directory: "/work" }, message: "Location not found" })],
  ] as const)(`${action}: %i %o invalidates the listing until refresh`, async (status, body) => {
    const failed = await rejected(attempt, Response.json(body, { status }))
    expect(failed.page.rows).toEqual([])
    expect(failed.page.next).toBeUndefined()
    expect(failed.page.accountContext).toBeUndefined()
    expect(failed.manualId).toBe("")
    expect(externalView(failed).editable).toBe(false)
    expect(transition(failed, { type: "manual" })).toBe(failed)
    expect(transition(failed, select)).toBe(failed)
    expect(transition(failed, { type: "more" })).toBe(failed)
    expect(formatServerError(externalView(failed).error?.cause)).toBe(body.message)
    const retry = pending(transition(failed, { type: "refresh" }))
    expect(retry).toEqual(
      status === 400
        ? { type: "sessions", input: { backend: "a", location: { directory: "/work" } } }
        : { type: "backends", location: { directory: "/work" } },
    )
  })

  test(`${action}: 404 ProviderNotFoundError rediscovers backends and cannot loop on a stale provider`, async () => {
    const missing = () =>
      Response.json(errors.ProviderNotFoundError({ providerID: "a", message: "Removed" }), { status: 404 })

    const rediscover = await rejected(attempt, missing())
    expect(rediscover.page.rows).toEqual([])
    expect(rediscover.page.next).toBeUndefined()
    expect(rediscover.backend).toBeUndefined()
    expect(rediscover.manualId).toBe("")
    expect(transition(rediscover, select)).toBe(rediscover)
    expect(pending(rediscover)).toEqual({ type: "backends", location: { directory: "/work" } })
    const stale = transition(rediscover, { type: "discovered", request: pending(rediscover), backends: [first] })
    const failed = await rejected(stale, missing())
    expect(externalView(failed).request).toBeUndefined()
    const retry = transition(failed, { type: "refresh" })
    expect(pending(retry).type).toBe("backends")
    const recovered = transition(retry, { type: "discovered", request: pending(retry), backends: [second] })
    expect(pending(recovered)).toMatchObject({ type: "sessions", input: { backend: "b" } })
  })

  test(`${action}: 503 ServiceUnavailableError preserves the rows and cursor for retry`, async () => {
    const body = errors.ServiceUnavailableError({ service: "a", message: "Offline" })
    const failed = await rejected(attempt, Response.json(body, { status: 503 }))
    expect(failed.page).toBe(start.page)
    expect(failed.manualId).toBe("draft")
    const retry = transition(failed, action === "open" ? select : { type: "more" })
    expect(pending(retry)).toEqual(pending(attempt))
    expect(pending(retry)).not.toBe(pending(attempt))
  })
}

test.each([new ClientError("Transport"), new DOMException("Timed out", "TimeoutError")])(
  "%s permits discovery and open retries",
  (cause) => {
    const fail = (state: ExternalState) => transition(state, { type: "failed", request: pending(state), cause })

    expect(pending(transition(fail(discover("/work")), { type: "refresh" })).type).toBe("backends")
    const start = listed(listing())
    const select = { type: "select", row: start.page.rows[0]! } as const
    const failed = fail(transition(start, select))
    expect(pending(transition(failed, select)).type).toBe("open")
  },
)
