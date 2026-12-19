import { For } from "solid-js"
import { ExternalSessionLabel } from "./external-session-label"
import { visibleRows } from "./external-session-model"

export default {
  title: "External session label",
  id: "external-session-label",
}

export const DuplicateRtl = () => {
  const rows = visibleRows(
    {
      rows: [
        { sessionId: "shared-session-1", title: "جلسة", cwd: "/work" },
        { sessionId: "shared-session-2", title: "جلسة", cwd: "/work" },
      ],
      cursors: new Set(),
    },
    "",
  )

  return (
    <div class="flex flex-col gap-2">
      <For each={rows}>{(item) => <ExternalSessionLabel item={item} />}</For>
    </div>
  )
}
