import { Button } from "@opencode/ui/button"
import { For, Show, createMemo, createSignal, createUniqueId } from "solid-js"
import { useLanguage } from "@/runtime/i18n/language"
import type { ExternalHistoryModel } from "./external-history-model"

export function ExternalHistoryPanel(props: { model: ExternalHistoryModel }) {
  const language = useLanguage()
  const hint = createUniqueId()
  const view = props.model.view

  const synced = createMemo(() => {
    const time = view()?.history?.syncedAt

    if (time === undefined) return

    return language.t("session.external.synced", { time: new Date(time).toLocaleString(language.intl()) })
  })

  return (
    <Show when={view()}>
      {(current) => {
        // Native details owns disclosure. Avoid building thousands of entry nodes while it is closed.
        const [open, setOpen] = createSignal(false)

        return (
          <details
            class="max-h-[40%] shrink-0 overflow-y-auto border-b border-v2-border-border-muted px-4 text-[13px] leading-[var(--line-height-base)] text-v2-text-text-base [overflow-wrap:anywhere]"
            on:toggle={(event) => setOpen(event.currentTarget.open)}
          >
            <summary class="sticky top-0 cursor-pointer bg-v2-background-bg-base py-2">
              <strong>{language.t("session.external.title")}</strong>
              <span class="ms-2 text-v2-text-text-muted">
                {language.t("session.external.source", { backend: current().backend })}
              </span>
              <span class="ms-2 text-v2-text-text-muted" role="status">
                {synced()}
                <Show when={current().history?.supported === false}>
                  <span class="ms-2">{language.t("session.external.unsupported")}</span>
                </Show>
              </span>
            </summary>
            <div class="flex flex-wrap items-center gap-2 pb-1">
              <code class="min-w-0 flex-auto whitespace-pre-wrap">{current().externalID}</code>
              <Button size="small" disabled={!!current().busy} onClick={() => void current().sync()}>
                {language.t(current().busy === "syncHistory" ? "session.external.syncing" : "session.external.sync")}
              </Button>
              <Button
                size="small"
                variant="ghost-muted"
                aria-describedby={hint}
                disabled={!!current().busy}
                onClick={() => void current().unbind()}
              >
                {language.t(current().busy === "unbind" ? "session.external.unbinding" : "session.external.unbind")}
              </Button>
            </div>
            <p id={hint} class="pb-2 text-v2-text-text-muted">
              {language.t("session.external.detach")}
            </p>
            <Show when={!current().history?.snapshot?.entries.length && current().history?.supported !== false}>
              <p class="pb-2">{language.t("session.external.empty")}</p>
            </Show>
            <For each={open() ? current().history?.snapshot?.entries : undefined}>
              {(entry) => (
                <div class="pb-3">
                  <div class="font-medium text-v2-text-text-muted">
                    {language.t(`session.external.${entry.type}`)}
                    <Show when={entry.type === "tool_call" && entry.status}>
                      {(status) => <span class="ms-2">{language.t(`session.external.${status()}`)}</span>}
                    </Show>
                  </div>
                  <p dir="auto" class="whitespace-pre-wrap">
                    {entry.type === "tool_call" ? entry.title : entry.text}
                  </p>
                </div>
              )}
            </For>
          </details>
        )
      }}
    </Show>
  )
}
