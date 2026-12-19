import { createEffect, createSignal, createUniqueId, on, onCleanup, type Accessor, type JSX } from "solid-js"
import { useDialog } from "@opencode/ui/context/dialog"
import { useLanguage } from "@/runtime/i18n/language"
import { useData } from "@/runtime/server/current"
import { formatServerError } from "@/runtime/server/errors"
import { showToast } from "@/shell/notifications/toast"
import {
  createSessionCommandsState,
  transitionSessionCommands,
  type SessionCommandsEffect,
  type SessionCommandsEvent,
} from "./machine"

export function useExternalSessionCommand(input: {
  ownerKey: Accessor<string>
  directory: Accessor<string | undefined>
}) {
  const dialog = useDialog()
  const language = useLanguage()
  const data = useData()

  const location = () => {
    const directory = input.directory()

    return directory ? { directory } : undefined
  }

  const enabled = () => {
    const current = location()

    return !!current && data.location.flag("acp_external_sessions", current) === true
  }

  const id = createUniqueId()
  const [state, setState] = createSignal(createSessionCommandsState())
  const dialogs: Partial<Record<"external", { ownerKey: string; render: () => JSX.Element }>> = {}
  let timer: ReturnType<typeof setTimeout> | undefined

  const dispatch = (event: SessionCommandsEvent) => {
    const next = transitionSessionCommands(state(), event)

    if (next.state !== state()) setState(next.state)
    next.effects.forEach((effect) =>
      Promise.try(() => run(effect)).catch((cause: unknown) => console.error("[external-session]", cause)),
    )
  }

  const run = (effect: SessionCommandsEffect) => {
    if (effect.type === "dialog.load") {
      const attempt = effect.attempt
      const ownerKey = input.ownerKey()
      clearTimeout(timer)
      timer = setTimeout(() => dispatch({ type: "dialog.timed-out", attempt }), effect.timeoutMs)
      import("./external-session-dialog").then(
        ({ ExternalSessionDialog }) => {
          dialogs.external = {
            ownerKey,
            render: () => {
              const directory = input.directory()

              return directory && <ExternalSessionDialog directory={directory} />
            },
          }
          dispatch({ type: "dialog.loaded", attempt })
        },
        (cause: unknown) => dispatch({ type: "dialog.load-failed", attempt, cause }),
      )

      return
    }

    if (effect.type === "dialog.cancel") {
      clearTimeout(timer)
      timer = undefined

      return
    }

    if (effect.type === "dialog.show") {
      const loaded = dialogs.external

      if (enabled() && loaded?.ownerKey === input.ownerKey()) dialog.show(loaded.render, undefined, id)

      return
    }

    if (effect.type === "toast.request-failed")
      showToast({ title: formatServerError(effect.cause, language.t, language.t("common.requestFailed")) })
  }

  createEffect(() => {
    const current = location()

    if (current) void data.location.flags.sync(current).catch(() => undefined)
  })
  createEffect(on(input.ownerKey, (value) => dispatch({ type: "session.changed", sessionKey: value }), { defer: true }))
  createEffect(() => {
    if (!enabled()) dialog.close(id)
  })
  onCleanup(() => {
    dispatch({ type: "disposed" })
    dialog.close(id)
  })

  return () => {
    if (!enabled()) return []

    return [
      {
        id: "session.external",
        title: language.t("command.session.external"),
        onSelect: () =>
          dispatch({ type: "dialog.requested", kind: "external", sessionKey: input.ownerKey() }),
      },
    ]
  }
}
