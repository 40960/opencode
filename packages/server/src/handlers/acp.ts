import { Bus } from "@opencode/core/bus"
import { Database } from "@opencode/core/database/database"
import { KV } from "@opencode/core/kv"
import { Session } from "@opencode/core/session"
import { SessionAcpExternal } from "@opencode/core/session/acp/external"
import {
  ForbiddenError,
  InvalidRequestError,
  ProviderNotFoundError,
  ServiceUnavailableError,
} from "@opencode/protocol/errors"
import { Effect } from "effect"
import { HttpApiBuilder } from "effect/http-api"
import { Api } from "../api"
import { response } from "../location"
import { missingSession } from "./session-error"

export const AcpHandler = HttpApiBuilder.group(Api, "server.acp", (handlers) =>
  Effect.gen(function* () {
    const kv = yield* KV.Service
    const sessions = yield* Session.Service
    const db = yield* Database.Service
    const bus = yield* Bus.Service
    const bound = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
      effect.pipe(
        Effect.provideService(KV.Service, kv),
        Effect.provideService(Session.Service, sessions),
        Effect.provideService(Database.Service, db),
        Effect.provideService(Bus.Service, bus),
      )
    const errors = {
      "Session.NotFoundError": missingSession,
      "SessionAcpExternal.FeatureDisabledError": (error: SessionAcpExternal.FeatureDisabledError) =>
        new ForbiddenError({ message: error.message }),
      "SessionAcpExternal.InvalidSessionIdError": (error: SessionAcpExternal.InvalidSessionIdError) =>
        new InvalidRequestError({ field: "sessionID", message: error.message }),
      "SessionAcpExternal.BackendUnavailableError": (error: SessionAcpExternal.BackendUnavailableError) =>
        new ServiceUnavailableError({ service: error.backendID, message: error.message }),
    }
    const history = (sessionID: Session.ID, sync: boolean) =>
      SessionAcpExternal.history(sessionID, sync).pipe(
        Effect.catchTags({
          ...errors,
          "SessionAcpExternal.BackendNotFoundError": (error) =>
            new ProviderNotFoundError({ providerID: error.backendID, message: error.message }),
          "SessionAcpExternal.AccountContextMismatchError": (error) =>
            new InvalidRequestError({ field: "accountContext", message: error.message }),
        }),
        bound,
      )
    return handlers
      .handle("acp.history", (ctx) => history(ctx.params.sessionID, false))
      .handle("acp.syncHistory", (ctx) => history(ctx.params.sessionID, true))
      .handle("acp.unbind", (ctx) =>
        bound(SessionAcpExternal.unbind(ctx.params.sessionID)).pipe(Effect.catchTags(errors)),
      )
      .handle(
        "acp.backends",
        Effect.fnUntraced(function* () {
          return yield* response(
            SessionAcpExternal.listBackends().pipe(
              Effect.catchTag(
                "SessionAcpExternal.FeatureDisabledError",
                (error) => new ForbiddenError({ message: error.message }),
              ),
            ),
          )
        }),
      )
      .handle(
        "acp.sessions",
        Effect.fnUntraced(function* (ctx) {
          return yield* response(
            SessionAcpExternal.listExternalSessions({
              backendID: ctx.params.backend,
              cursor: ctx.query.cursor,
            }).pipe(
              bound,
              Effect.catchTag(
                "SessionAcpExternal.FeatureDisabledError",
                (error) => new ForbiddenError({ message: error.message }),
              ),
              Effect.catchTag(
                "SessionAcpExternal.BackendNotFoundError",
                (error) =>
                  new ProviderNotFoundError({
                    providerID: error.backendID,
                    message: error.message,
                  }),
              ),
              Effect.catchTag(
                "SessionAcpExternal.ListFailedError",
                (error) =>
                  new ServiceUnavailableError({
                    service: error.backendID,
                    message: error.message,
                  }),
              ),
            ),
          )
        }),
      )
      .handle(
        "acp.open",
        Effect.fnUntraced(function* (ctx) {
          return yield* SessionAcpExternal.openExternalSession({
            backendID: ctx.params.backend,
            sessionId: ctx.payload.sessionId,
            title: ctx.payload.title,
            accountContext: ctx.payload.accountContext,
          }).pipe(
            Effect.provideService(KV.Service, kv),
            Effect.provideService(Session.Service, sessions),
            Effect.catchTag(
              "SessionAcpExternal.FeatureDisabledError",
              (error) => new ForbiddenError({ message: error.message }),
            ),
            Effect.catchTag(
              "SessionAcpExternal.BackendNotFoundError",
              (error) =>
                new ProviderNotFoundError({
                  providerID: error.backendID,
                  message: error.message,
                }),
            ),
            Effect.catchTag(
              "SessionAcpExternal.BackendUnavailableError",
              (error) =>
                new ServiceUnavailableError({
                  service: error.backendID,
                  message: error.message,
                }),
            ),
            Effect.catchTag(
              "SessionAcpExternal.InvalidSessionIdError",
              (error) =>
                new InvalidRequestError({
                  field: "sessionId",
                  message: error.message,
                }),
            ),
            Effect.catchTag(
              "SessionAcpExternal.AccountContextMismatchError",
              (error) =>
                new InvalidRequestError({
                  field: "accountContext",
                  message: error.message,
                }),
            ),
            Effect.catchTag(
              "Session.NotFoundError",
              (error) =>
                new InvalidRequestError({
                  message: error.message,
                }),
            ),
          )
        }),
      )
  }),
)
