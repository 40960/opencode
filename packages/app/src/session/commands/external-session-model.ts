import {
  ClientError,
  isInvalidRequestError,
  isProviderNotFoundError,
  isServiceUnavailableError,
  type AcpBackendInfo,
  type AcpExternalSession,
  type AcpExternalSessionList,
  type ExperimentalAcpOpenInput,
  type ExperimentalAcpSessionsInput,
} from "@opencode/client/promise"

type Request =
  | { type: "backends"; location: { directory: string } }
  | { type: "sessions"; input: ExperimentalAcpSessionsInput }
  | { type: "open"; input: ExperimentalAcpOpenInput }

type Page = {
  rows: AcpExternalSession[]
  cursors: Set<string>
  next?: string
  accountContext?: string
  supportsList?: boolean
}

export type ExternalState = {
  directory: string
  providerRecovery: "available" | "used"
  backends: AcpBackendInfo[]
  backend?: AcpBackendInfo
  page: Page
  manualId: string
  phase:
    | { type: "pending"; request: Request }
    | { type: "ready"; error?: { cause: unknown; operation: Request["type"] } }
    | { type: "opened"; id: string }
    | { type: "closed" }
}

export type ExternalEvent =
  | { type: "location"; directory: string }
  | { type: "backend"; backend: AcpBackendInfo }
  | { type: "refresh" | "more" | "close" | "manual" }
  | { type: "select"; row: AcpExternalSession }
  | { type: "input"; id: string }
  | { type: "discovered"; request: Request; backends: AcpBackendInfo[] }
  | { type: "listed"; request: Request; page: AcpExternalSessionList }
  | { type: "opened"; request: Request; id: string }
  | { type: "failed"; request: Request; cause: unknown }

function empty(): Page {
  return { rows: [], cursors: new Set() }
}

export function discover(
  directory: string,
  providerRecovery: ExternalState["providerRecovery"] = "available",
): ExternalState {
  return {
    directory,
    providerRecovery,
    backends: [],
    page: empty(),
    manualId: "",
    phase: { type: "pending", request: { type: "backends", location: { directory } } },
  }
}

function list(state: ExternalState, backend: AcpBackendInfo, cursor?: string): ExternalState {
  const input = { location: { directory: state.directory }, backend: backend.id, cursor }

  return {
    ...state,
    backend,
    page: cursor ? state.page : empty(),
    manualId: cursor ? state.manualId : "",
    phase: { type: "pending", request: { type: "sessions", input } },
  }
}

export function transition(state: ExternalState, event: ExternalEvent): ExternalState {
  const phase = state.phase

  if (phase.type === "closed") return state

  if (event.type === "close") return { ...state, phase: { type: "closed" } }

  if (event.type === "location") return event.directory === state.directory ? state : discover(event.directory)

  if (phase.type === "opened") return state

  // Each request object identifies one attempt, even when switching back to the same backend or directory.
  if ("request" in event && (phase.type !== "pending" || event.request !== phase.request)) return state
  const backend = state.backend
  const page = state.page

  switch (event.type) {
    case "failed": {
      const cause = event.cause
      const ready = { type: "ready", error: { cause, operation: event.request.type } } as const

      if (
        isServiceUnavailableError(cause) ||
        (cause instanceof ClientError && cause.reason === "Transport") ||
        (cause instanceof DOMException && cause.name === "TimeoutError")
      )
        return { ...state, phase: ready }

      // An account mismatch invalidates the listing, not the backend. Refresh from page one.
      if (isInvalidRequestError(cause) && cause.field === "accountContext")
        return { ...state, page: empty(), manualId: "", phase: ready }

      if (isInvalidRequestError(cause) && cause.field === "sessionId") return { ...state, phase: ready }

      // The selected provider can disappear between discovery and any later request. Rediscover once automatically;
      // another miss stops with a retryable error instead of cycling between discovery and the first page.
      if (isProviderNotFoundError(cause)) {
        if (state.providerRecovery === "available") return discover(state.directory, "used")

        return { ...discover(state.directory, "used"), phase: ready }
      }

      // Forbidden, missing location and other permanent failures leave no actionable backend.
      return { ...discover(state.directory), phase: ready }
    }

    case "discovered": {
      const first = event.backends[0]

      return first ? list({ ...state, backends: event.backends }, first) : { ...state, phase: { type: "ready" } }
    }

    case "listed": {
      if (!backend || event.request.type !== "sessions") return state
      const cursor = event.request.input.cursor
      const incoming = event.page

      if (cursor && page.accountContext !== incoming.accountContext) return list(state, backend)
      const cursors = new Set(page.cursors)

      if (cursor) cursors.add(cursor)
      const rows = [...page.rows]
      const seen = new Set(rows.map((row) => row.sessionId))

      for (const row of incoming.sessions) {
        if (seen.has(row.sessionId)) continue
        seen.add(row.sessionId)
        rows.push({ ...row })
      }

      const next = incoming.nextCursor

      return {
        ...state,
        providerRecovery: "available",
        page: {
          rows,
          cursors,
          next: incoming.supportsList && next && !cursors.has(next) ? next : undefined,
          accountContext: incoming.accountContext,
          supportsList: incoming.supportsList,
        },
        phase: { type: "ready" },
      }
    }

    case "opened":
      return { ...state, phase: { type: "opened", id: event.id } }
    case "backend":
      return phase.type === "pending" && phase.request.type === "open" ? state : list(state, event.backend)
    case "refresh":
      if (phase.type !== "ready") return state

      return backend ? list(state, backend) : discover(state.directory)
    case "more":
      return phase.type === "ready" && backend && page.next ? list(state, backend, page.next) : state
    case "input":
      return canEdit(state) ? { ...state, manualId: event.id } : state
    case "manual":
    case "select": {
      if (!backend || phase.type !== "ready") return state

      if (event.type === "select" && !page.rows.includes(event.row)) return state
      const sessionId = event.type === "select" ? event.row.sessionId : state.manualId

      if (!sessionId.trim()) return state

      const input = {
        location: { directory: state.directory },
        backend: backend.id,
        sessionId,
        accountContext: page.accountContext,
        title: event.type === "select" ? event.row.title : undefined,
      }

      return { ...state, phase: { type: "pending", request: { type: "open", input } } }
    }
  }
}

function canEdit(state: ExternalState) {
  return state.phase.type === "ready" && state.page.supportsList !== undefined
}

export function externalView(state: ExternalState) {
  const phase = state.phase

  return {
    request: phase.type === "pending" ? phase.request : undefined,
    opening: phase.type === "pending" && phase.request.type === "open",
    busy: phase.type !== "ready",
    editable: canEdit(state),
    error: phase.type === "ready" ? phase.error : undefined,
    opened: phase.type === "opened" ? phase.id : undefined,
  }
}

export function visibleRows(page: Page, filter: string) {
  const query = filter.trim().toLowerCase()

  const rows = page.rows.filter(
    (row) => row.sessionId.toLowerCase().includes(query) || row.title?.toLowerCase().includes(query),
  )

  // Hide the common prefix so a narrow picker still shows what distinguishes equal titles.
  const groups = Map.groupBy(rows, (row) => row.title?.trim())
  const prefixes = new Map<string, number>()

  for (const [title, group] of groups) {
    if (!title || group.length < 2) continue
    const first = group[0]!.sessionId
    let offset = 0

    while (offset < first.length && group.every((row) => row.sessionId[offset] === first[offset])) offset++
    prefixes.set(title, Math.max(0, offset - 2))
  }

  return rows.map((row) => {
    const title = row.title?.trim()

    if (!title) return { row, title: undefined, displayIdTag: row.sessionId }
    const start = prefixes.get(title)

    if (start === undefined) return { row, title, displayIdTag: undefined }
    const tag = start ? `…${row.sessionId.slice(start)}` : row.sessionId

    return { row, title, displayIdTag: tag }
  })
}
