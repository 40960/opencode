import { Permission } from "@opencode/core/permission"
import { PermissionPolicy } from "@opencode/core/permission/policy"
import { Effect, Layer } from "effect"

export const permissionLayer = (overrides: Partial<Permission.Interface> = {}) =>
  Layer.mock(Permission.Service, {
    close: Effect.void,
    forSession: () => Effect.succeed([]),
    nested: () => Effect.void,
    ...overrides,
  })

export const permissionService = (overrides: Partial<Permission.Interface> = {}) =>
  Effect.runSync(
    Effect.gen(function* () {
      return yield* Permission.Service
    }).pipe(Effect.provide(permissionLayer(overrides))),
  )

export interface PolicyPermissionState {
  rules: Permission.Ruleset
  assertions: Array<{ input: Permission.AssertInput; options?: Permission.AssertOptions }>
}

/** A permission layer that evaluates real rules against the request aliases, failing asks like an unavailable approver. */
export const policyPermissionLayer = (state: PolicyPermissionState) =>
  permissionLayer({
    assert: (input, options) =>
      Effect.sync(() => void state.assertions.push(options === undefined ? { input } : { input, options })).pipe(
        Effect.andThen(
          Effect.suspend(() => {
            const aliases = options?.aliases
            const effect = PermissionPolicy.evaluateAll(
              PermissionPolicy.fromRules(state.rules),
              input.action,
              input.resources,
              aliases === undefined ? undefined : { aliases: (resource) => aliases[resource] ?? [] },
            )
            if (effect === "allow") return Effect.void
            if (effect === "deny")
              return Effect.fail(
                new Permission.BlockedError({
                  rules: state.rules,
                  permission: input.action,
                  resources: input.resources,
                }),
              )
            return Effect.fail(
              new Permission.BlockedError({
                rules: state.rules,
                permission: input.action,
                resources: input.resources,
                reason: `Permission requires approval: ${input.action}`,
              }),
            )
          }),
        ),
      ),
  })
