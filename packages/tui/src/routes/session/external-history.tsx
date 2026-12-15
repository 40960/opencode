import { createExternalHistory, type ExternalHistoryView } from "@opencode/client/solid"
import type { SessionInfo } from "@opencode/client"
import { TextAttributes } from "@opentui/core"
import { createMemo, For, Show } from "solid-js"
import { useAcpExternalSessions } from "../../config/flag"
import { useClient } from "../../context/client"
import { useData } from "../../context/data"
import { useTheme } from "../../context/theme"
import { useDialog } from "../../ui/dialog"
import { useToast } from "../../ui/toast"
import { errorMessage } from "../../util/error"

const unsupported = "Passive history sync is not supported by this harness"
const labels = { user: "User", assistant: "Assistant", thought: "Thought", tool_call: "Tool" }

export function useExternalHistory(session: () => SessionInfo | undefined) {
  const enabled = useAcpExternalSessions()
  const client = useClient()
  const data = useData()
  const toast = useToast()
  const dialog = useDialog()
  const view = createExternalHistory({
    session: () => (enabled() ? session() : undefined),
    on: data.on,
    api: () => client.api.experimental.acp,
    sessions: data.session,
    onError: toast.error,
    onSync: (history) =>
      toast.show(
        history.supported === false
          ? { message: unsupported, variant: "info" }
          : { message: "External history synced", variant: "success" },
      ),
  })
  const commands = createMemo(() => {
    const current = view()
    if (!current) return []
    return [
      {
        id: "session.external.sync",
        title: "Sync external history",
        group: "Session",
        enabled: !current.busy,
        run: () => {
          dialog.clear()
          void current.sync()
        },
      },
      {
        id: "session.external.unbind",
        title: "Unbind external session",
        group: "Session",
        enabled: !current.busy,
        run: () => {
          dialog.clear()
          void current.unbind()
        },
      },
    ]
  })
  return { view, commands }
}

export function ExternalHistory(props: { view: ExternalHistoryView }) {
  const theme = useTheme()
  const entries = () => props.view.history?.snapshot?.entries
  const synced = () => {
    const time = props.view.history?.syncedAt
    if (time !== undefined) return new Date(time).toLocaleString()
  }
  const status = () => {
    if (props.view.busy === "syncHistory") return "Syncing external history…"
    if (props.view.busy === "unbind") return "Unbinding external session…"
    if (props.view.history?.supported === false) return unsupported
    if (!entries()?.length) return "Use “Sync external history” to read this session."
  }
  return (
    <box flexShrink={0} border={["left"]} borderColor={theme.border.base} paddingLeft={1} marginBottom={1}>
      <text fg={theme.text.base} attributes={TextAttributes.BOLD}>
        External history · {props.view.backend} · Read-only
      </text>
      <Show when={synced()}>{(time) => <text fg={theme.text.muted}>Synced {time()}</text>}</Show>
      <Show when={props.view.error}>
        {(error) => <text fg={theme.text.feedback.error.base}>{errorMessage(error())}</text>}
      </Show>
      <Show when={status()}>{(message) => <text fg={theme.text.muted}>{message()}</text>}</Show>
      <For each={entries()}>
        {(entry) => (
          <text fg={entry.type === "thought" ? theme.text.muted : theme.text.base} wrapMode="word">
            <span style={{ fg: theme.text.muted }}>{labels[entry.type]} · </span>
            {entry.type === "tool_call"
              ? `${entry.title}${entry.status ? ` (${entry.status.replace("_", " ")})` : ""}`
              : entry.text}
          </text>
        )}
      </For>
    </box>
  )
}
