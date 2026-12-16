import { AcpHistory } from "@opencode/schema/acp-history"
import { Location } from "@opencode/schema/location"
import { Provider } from "@opencode/schema/provider"
import { Session } from "@opencode/schema/session"
import { optional } from "@opencode/schema/schema"
import { Context, Schema, Struct } from "effect"
import { HttpApiEndpoint, HttpApiGroup, HttpApiMiddleware, OpenApi } from "effect/http-api"
import {
  ForbiddenError,
  InvalidRequestError,
  ProviderNotFoundError,
  ServiceUnavailableError,
  SessionNotFoundError,
} from "../errors.js"
import { LocationQuery, locationQueryOpenApi } from "./location.js"

const PublicSessionInfo = Schema.Struct({
  ...Struct.omit(Session.Info.fields, ["location"]),
  location: Location.PublicRef,
}).annotate({ identifier: "Session.Info" })

export const AcpBackendInfo = Schema.Struct({
  id: Schema.String,
  name: Schema.String,
  providerID: Provider.ID,
}).annotate({ identifier: "AcpBackendInfo" })

export const AcpExternalSession = Schema.Struct({
  sessionId: Schema.String,
  cwd: Schema.String,
  title: Schema.String.pipe(optional),
  updatedAt: Schema.String.pipe(optional),
}).annotate({ identifier: "AcpExternalSession" })

export const AcpExternalSessionList = Schema.Struct({
  supportsList: Schema.Boolean,
  sessions: Schema.Array(AcpExternalSession),
  nextCursor: Schema.String.pipe(optional),
  accountContext: Schema.String.pipe(optional),
}).annotate({ identifier: "AcpExternalSessionList" })

export const AcpOpenExternalPayload = Schema.Struct({
  sessionId: Schema.String,
  title: Schema.String.pipe(optional),
  accountContext: Schema.String.pipe(optional),
}).annotate({ identifier: "AcpOpenExternalPayload" })

export const AcpOpenExternalResponse = Schema.Struct({
  session: PublicSessionInfo,
  created: Schema.Boolean,
  backendID: Schema.String,
  externalSessionId: Schema.String,
}).annotate({ identifier: "AcpOpenExternalResponse" })

const AcpSessionsQuery = Schema.Struct({
  ...LocationQuery.fields,
  cursor: Schema.String.pipe(Schema.optional).annotateKey({
    description: "Opaque pagination cursor returned by a previous session/list response.",
  }),
})

export const AcpGroup = HttpApiGroup.make("server.acp")
  .add(
    HttpApiEndpoint.get("acp.backends", "/api/experimental/acp/backends", {
      query: LocationQuery,
      success: Location.response(Schema.Array(AcpBackendInfo)),
      error: [ForbiddenError],
    })
      .annotateMerge(locationQueryOpenApi)
      .annotateMerge(
        OpenApi.annotations({
          identifier: "experimental.acp.backends",
          summary: "List enabled ACP backends",
          description:
            "Return every ACP backend enabled for the selected location. Experimental: may change without compatibility guarantees.",
        }),
      ),
  )
  .add(
    HttpApiEndpoint.get("acp.sessions", "/api/experimental/acp/backends/:backend/sessions", {
      params: { backend: Schema.String },
      query: AcpSessionsQuery,
      success: Location.response(AcpExternalSessionList),
      error: [ForbiddenError, ProviderNotFoundError, ServiceUnavailableError],
    })
      .annotateMerge(locationQueryOpenApi)
      .annotateMerge(
        OpenApi.annotations({
          identifier: "experimental.acp.sessions",
          summary: "List external ACP sessions",
          description:
            "Query an enabled ACP backend for saved sessions belonging to the selected location using standard ACP session/list. Experimental: may change without compatibility guarantees.",
        }),
      ),
  )
  .add(
    HttpApiEndpoint.post("acp.open", "/api/experimental/acp/backends/:backend/sessions/open", {
      params: { backend: Schema.String },
      query: LocationQuery,
      payload: AcpOpenExternalPayload,
      success: AcpOpenExternalResponse,
      error: [ForbiddenError, ProviderNotFoundError, InvalidRequestError, ServiceUnavailableError],
    })
      .annotateMerge(locationQueryOpenApi)
      .annotateMerge(
        OpenApi.annotations({
          identifier: "experimental.acp.open",
          summary: "Attach an external ACP session",
          description:
            "Lazily bind an existing external ACP session ID to an OpenCode session in the selected location without spawning the ACP agent or falling back to session/new. Attaches without sending a prompt; the harness checks the session when you first continue it, and project matching depends on the harness. Reopening the same target reuses its OpenCode session. Experimental: may change without compatibility guarantees.",
        }),
      ),
  )
  .annotateMerge(OpenApi.annotations({ title: "experimental" }))

const history = {
  params: { sessionID: Session.ID },
  success: AcpHistory,
  error: [ForbiddenError, InvalidRequestError, SessionNotFoundError, ProviderNotFoundError, ServiceUnavailableError],
} as const

export const makeAcpGroup = <
  LocationId extends HttpApiMiddleware.AnyId,
  LocationService,
  SessionLocationId extends HttpApiMiddleware.AnyId,
  SessionLocationService,
>(
  locationMiddleware: Context.Key<LocationId, LocationService>,
  sessionLocationMiddleware: Context.Key<SessionLocationId, SessionLocationService>,
) =>
  AcpGroup.middleware(locationMiddleware)
    .add(
      HttpApiEndpoint.get("acp.history", "/api/experimental/acp/sessions/:sessionID/history", history)
        .middleware(sessionLocationMiddleware)
        .annotateMerge(
          OpenApi.annotations({
            identifier: "experimental.acp.history",
            summary: "Get cached external ACP history",
            description:
              "Read the authorized display snapshot without starting the harness. Support is null until negotiated. Experimental: may change without compatibility guarantees.",
          }),
        ),
    )
    .add(
      HttpApiEndpoint.post("acp.syncHistory", "/api/experimental/acp/sessions/:sessionID/history/sync", history)
        .middleware(sessionLocationMiddleware)
        .annotateMerge(
          OpenApi.annotations({
            identifier: "experimental.acp.syncHistory",
            summary: "Refresh external ACP history",
            description:
              "Replace the display snapshot using passive read only. List sessions first to confirm the project. Experimental: may change without compatibility guarantees.",
          }),
        ),
    )
    .add(
      HttpApiEndpoint.post("acp.unbind", "/api/experimental/acp/sessions/:sessionID/unbind", {
        params: { sessionID: Session.ID },
        success: Schema.Struct({ sessionID: Session.ID, detached: Schema.Literal(true) }),
        error: [ForbiddenError, InvalidRequestError, SessionNotFoundError, ServiceUnavailableError],
      })
        .middleware(sessionLocationMiddleware)
        .annotateMerge(
          OpenApi.annotations({
            identifier: "experimental.acp.unbind",
            summary: "Detach an external ACP session",
            description:
              "Wait for the external writer to exit, then remove the local association without changing the harness conversation. Experimental: may change without compatibility guarantees.",
          }),
        ),
    )
