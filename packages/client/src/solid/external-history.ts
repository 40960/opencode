import { createEffect, createMemo, createSignal, onCleanup, untrack } from "solid-js"
import type { Data } from "./data"
import {
  ClientError,
  OpenCode,
  isForbiddenError,
  isInvalidRequestError,
  isLocationNotFoundError,
  isProviderNotFoundError,
  isServiceUnavailableError,
  isSessionNotFoundError,
  isUnauthorizedError,
  type AcpHistory,
  type LocationRef,
  type OpenCodeClient,
  type SessionInfo,
} from "../promise"

type Operation = "history" | "syncHistory" | "unbind"
type Request = { operation: Operation; signal: AbortSignal }
type State =
  | { status: "initial" }
  | { status: "closed" }
  | { status: "pending"; request: Request; history?: AcpHistory }
  | { status: "ready"; history?: AcpHistory; error?: unknown }
type Event =
  | { type: "close" }
  | { type: "start"; request: Request }
  | { type: "received"; request: Request; history: AcpHistory }
  | { type: "detached"; request: Request }
  | { type: "failed"; request: Request; error: unknown; status?: number }

function unavailable(error: unknown, status?: number) {
  return (
    status === 401 ||
    status === 403 ||
    status === 404 ||
    isUnauthorizedError(error) ||
    isForbiddenError(error) ||
    isSessionNotFoundError(error) ||
    isProviderNotFoundError(error) ||
    isLocationNotFoundError(error)
  )
}

function transient(error: unknown, status?: number) {
  if (status !== undefined && status >= 400) return status === 408 || status === 429 || status >= 500
  return isServiceUnavailableError(error) || (error instanceof ClientError && error.reason === "Transport")
}

function transition(state: State, event: Event): State {
  if (state.status === "closed") return state
  if (event.type === "close") return { status: "closed" }
  if (event.type === "start") {
    if (state.status === "initial" && event.request.operation === "history") {
      return { status: "pending", request: event.request }
    }
    if (state.status !== "ready") return state
    return { status: "pending", request: event.request, history: state.history }
  }
  if (state.status !== "pending" || state.request !== event.request) return state
  if (event.type === "detached") return { status: "closed" }
  if (event.type === "failed") {
    const { error, status, request } = event
    if (request.operation === "history" && unavailable(error, status)) return { status: "closed" }
    const retryUnbind = request.operation === "unbind" && !unavailable(error, status) && !isInvalidRequestError(error)
    return { status: "ready", history: retryUnbind || transient(error, status) ? state.history : undefined, error }
  }
  const history = event.history
  // A harness without passive reads has no replacement for an already displayed snapshot.
  if (history.supported === false && !history.snapshot && state.history?.snapshot) {
    return { status: "ready", history: { ...state.history, supported: false } }
  }
  return { status: "ready", history }
}

type Selection = Pick<SessionInfo, "id" | "metadata"> & { location: LocationRef }

function binding(session?: Selection) {
  const raw = session?.metadata?.acpExternal
  if (!session || !raw || typeof raw !== "object" || Array.isArray(raw)) return
  const backend = raw.backendName ?? raw.backendID
  if (typeof backend !== "string" || typeof raw.sessionId !== "string") return
  return {
    sessionID: session.id,
    directory: session.location.directory,
    workspaceID: session.location.workspaceID,
    backend,
    backendID: raw.backendID,
    providerID: raw.providerID,
    externalID: raw.sessionId,
    account: raw.accountKey,
  }
}

export type ExternalHistoryOptions = {
  session: () => Selection | undefined
  on: Data["on"]
  api: () => Pick<OpenCodeClient["experimental"]["acp"], Operation>
  sessions: Pick<Data["session"], "invalidate" | "sync" | "detachExternal">
  onError: (error: unknown) => void
  onSync?: (history: AcpHistory) => void
}

/** One owner per selection, independent of the local message cache. Only explicit actions issue POSTs. */
export function createExternalHistory(input: ExternalHistoryOptions) {
  const selection = createMemo(() => binding(input.session()), undefined, {
    equals: (a, b) =>
      a?.sessionID === b?.sessionID &&
      a?.directory === b?.directory &&
      a?.workspaceID === b?.workspaceID &&
      a?.backendID === b?.backendID &&
      a?.providerID === b?.providerID &&
      a?.backend === b?.backend &&
      a?.externalID === b?.externalID &&
      a?.account === b?.account,
  })
  const [credential, invalidateCredential] = createSignal<void>(undefined, { equals: false })
  onCleanup(
    input.on("credential.switched", (event) => {
      const target = selection()
      if (!target) return
      const id = event.data.integrationID
      if (target.providerID === id || target.backendID === id || (!target.providerID && !target.backendID))
        invalidateCredential()
    }),
  )
  const current = createMemo(() => {
    const target = selection()
    if (!target) return
    credential()
    const [state, setState] = createSignal<State>({ status: "initial" })
    const lifetime = new AbortController()
    onCleanup(() => {
      setState((previous) => transition(previous, { type: "close" }))
      lifetime.abort()
    })

    const run = async (operation: Operation) => {
      const previous = untrack(state)
      if (selection() !== target) return
      const signal = AbortSignal.any([lifetime.signal, AbortSignal.timeout(45_000)])
      const request = { operation, signal }
      const pending = transition(previous, { type: "start", request })
      if (pending === previous) return
      setState(pending)
      const params = { sessionID: target.sessionID }
      const status = OpenCode.observeStatus(signal)
      const result = await Promise.try(async (): Promise<Event> => {
        const response = await input.api()[operation](params, { signal })
        if ("detached" in response) return { type: "detached", request }
        return { type: "received", request, history: response }
      }).catch((error): Event => {
        if (isInvalidRequestError(error) && error.message === "Session is not bound to an external ACP session")
          return { type: "detached", request }
        return { type: "failed", request, error, status: status() }
      })
      const next = transition(state(), result)
      if (next === state() || selection() !== target) return
      setState(next)
      if (result.type === "detached") {
        input.sessions.detachExternal(params.sessionID)
        if (operation !== "unbind") return
        input.sessions.invalidate(params.sessionID)
        await input.sessions.sync(params.sessionID).catch((error) => {
          if (!lifetime.signal.aborted) input.onError(error)
        })
      }
      if (result.type === "failed" && next.status !== "closed") input.onError(result.error)
      if (result.type === "received" && operation === "syncHistory") input.onSync?.(result.history)
    }

    createEffect(() => void untrack(() => run("history")))
    const actions = { sync: () => run("syncHistory"), unbind: () => run("unbind") }
    return () => {
      const value = state()
      if (value.status === "initial" || value.status === "closed") return
      if (value.status === "pending" && value.request.operation === "history") return
      return {
        ...actions,
        backend: target.backend,
        externalID: target.externalID,
        sessionID: target.sessionID,
        busy: value.status === "pending" ? value.request.operation : undefined,
        history: value.history,
        error: value.status === "ready" ? value.error : undefined,
      }
    }
  })
  return createMemo(() => current()?.())
}

export type ExternalHistoryView = NonNullable<ReturnType<ReturnType<typeof createExternalHistory>>>
