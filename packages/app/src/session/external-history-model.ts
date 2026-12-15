import { createExternalHistory, type ExternalHistoryOptions } from "@opencode/client/solid"
import { createMemo } from "solid-js"

export function createExternalHistoryModel(input: ExternalHistoryOptions) {
  const view = createExternalHistory(input)

  // Capture this selection's handlers. A palette opened on A must never detach B.
  const commands = createMemo(() => {
    const current = view()

    if (!current) return []

    return [
      { id: "session.external.sync", onSelect: current.sync, disabled: !!current.busy },
      { id: "session.external.unbind", onSelect: current.unbind, disabled: !!current.busy },
    ] as const
  })

  return { view, commands }
}

export type ExternalHistoryModel = ReturnType<typeof createExternalHistoryModel>
