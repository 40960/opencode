import { createEffect, createMemo, createSignal, on, onCleanup, Show } from "solid-js"
import { createStore } from "solid-js/store"
import { Button } from "@opencode/ui/button"
import { useDialog } from "@opencode/ui/context/dialog"
import { Dialog, DialogBody, DialogFooter, DialogHeader, DialogTitleGroup } from "@opencode/ui/dialog"
import { SearchList } from "@opencode/ui/search-list"
import { Select } from "@opencode/ui/select"
import { TextInput } from "@opencode/ui/text-input"
import { useLanguage } from "@/runtime/i18n/language"
import { useServerSDK } from "@/runtime/server/client"
import { useServer } from "@/runtime/server/current"
import { formatServerError } from "@/runtime/server/errors"
import { useTabs } from "@/shell/tabs/tabs"
import { discover, externalView, transition, visibleRows, type ExternalEvent } from "./external-session-model"
import { ExternalSessionLabel } from "./external-session-label"
import "@/shell/search-list.css"

export function ExternalSessionDialog(props: { directory: string }) {
  const dialog = useDialog()
  const language = useLanguage()
  const server = useServer()
  const tabs = useTabs()
  const sdk = useServerSDK()
  const [state, setState] = createSignal(discover(props.directory))
  const [fields, setFields] = createStore({ query: "" })
  const view = createMemo(() => externalView(state()))
  const page = createMemo(() => state().page)
  const items = createMemo(() => visibleRows(page(), fields.query))

  function dispatch(event: ExternalEvent) {
    setState((current) => transition(current, event))
  }

  createEffect(() => {
    if (dialog.closing) return dispatch({ type: "close" })
    dispatch({ type: "location", directory: props.directory })
  })
  onCleanup(() => dispatch({ type: "close" }))
  createEffect(
    on(
      createMemo(() => state().backend),
      () => setFields("query", ""),
    ),
  )

  createEffect(
    on(
      () => view().request,
      (request) => {
        if (!request || dialog.closing) return
        const controller = new AbortController()
        const options = { signal: controller.signal }

        const timer = setTimeout(() => {
          const cause = new DOMException(language.t("dialog.external.timeout"), "TimeoutError")
          dispatch({ type: "failed", request, cause })
        }, 30_000)

        onCleanup(() => {
          clearTimeout(timer)
          controller.abort()
        })

        const run = async (): Promise<ExternalEvent> => {
          const acp = sdk.api.experimental.acp

          if (request.type === "backends") {
            const result = await acp.backends({ location: request.location }, options)

            return { type: "discovered", request, backends: result.data }
          }

          if (request.type === "sessions") {
            const result = await acp.sessions(request.input, options)

            return { type: "listed", request, page: result.data }
          }

          const opened = await acp.open(request.input, options)

          return { type: "opened", request, id: opened.session.id }
        }

        void run().then(dispatch, (cause: unknown) => dispatch({ type: "failed", request, cause }))
      },
    ),
  )

  createEffect(() => {
    const id = view().opened

    if (!id || dialog.closing || state().directory !== props.directory) return
    dialog.close()
    tabs.select(tabs.addSessionTab({ server: server.key, sessionId: id }))
  })

  const empty = () => {
    if (view().busy || view().error) return

    if (!state().backend) return language.t("dialog.external.noBackends")

    if (state().page.supportsList === false) return language.t("dialog.external.manualOnly")

    if (fields.query.trim())
      return language.t(state().page.next ? "dialog.external.filtered" : "dialog.external.noMatches")

    return language.t(state().page.next ? "dialog.external.emptyPage" : "dialog.external.empty")
  }

  return (
    <Dialog class="search-list-dialog" size="large" fit>
      <DialogHeader>
        <DialogTitleGroup
          title={language.t("command.session.external")}
          description={<bdi dir="ltr">{props.directory}</bdi>}
        />
      </DialogHeader>
      <DialogBody class="search-list-body">
        <div class="flex items-center justify-between gap-2 px-3 pb-2">
          <Show when={state().backend}>
            <Select
              options={state().backends}
              current={state().backend}
              value={(backend) => backend.id}
              label={(backend) => backend.name}
              disabled={view().opening || state().backends.length < 2}
              aria-label={language.t("dialog.external.backend")}
              onSelect={(backend) => backend && dispatch({ type: "backend", backend })}
            />
          </Show>
          <Button size="small" variant="ghost" disabled={view().busy} onClick={() => dispatch({ type: "refresh" })}>
            {language.t(
              view().error && view().error?.operation !== "open" ? "common.retry" : "dialog.external.refresh",
            )}
          </Button>
        </div>
        <Show when={view().error}>
          {(error) => (
            <div role="alert" class="px-4 pb-2 text-13-regular">
              {formatServerError(error().cause, language.t, language.t("common.requestFailed"))}
            </div>
          )}
        </Show>
        <Show when={view().busy}>
          <div role="status" class="px-4 pb-2 text-13-regular">
            {language.t(view().opening ? "dialog.external.opening" : "common.loading")}
          </div>
        </Show>
        <SearchList
          query={fields.query}
          onQuery={(query) => setFields("query", query)}
          placeholder={language.t("dialog.external.filter")}
          items={items()}
          key={(item) => item.row.sessionId}
          empty={empty()}
          onSelect={(item) => dispatch({ type: "select", row: item.row })}
        >
          {(item, row) => (
            <div {...row} class="search-list-row" aria-disabled={view().busy} title={item().row.sessionId}>
              <span class="search-list-row-text">
                <ExternalSessionLabel item={item()} />
              </span>
              <span class="search-list-trailing">{updated(item().row.updatedAt)}</span>
            </div>
          )}
        </SearchList>
        <Show when={state().page.next && !fields.query.trim()}>
          <Button variant="ghost" disabled={view().busy} onClick={() => dispatch({ type: "more" })}>
            {language.t("common.loadMore")}
          </Button>
        </Show>
      </DialogBody>
      <Show when={state().backend}>
        <DialogFooter>
          <form
            class="flex w-full flex-col gap-2"
            onSubmit={(event) => {
              event.preventDefault()
              dispatch({ type: "manual" })
            }}
          >
            <div class="text-12-regular text-text-weak">{language.t("dialog.external.hint")}</div>
            <div class="flex items-center gap-2">
              <TextInput
                class="min-w-0 flex-1"
                value={state().manualId}
                onInput={(event) => dispatch({ type: "input", id: event.currentTarget.value })}
                placeholder={language.t("dialog.external.id")}
                aria-label={language.t("dialog.external.id")}
                autocomplete="off"
                spellcheck={false}
                readOnly={!view().editable}
              />
              <Button type="submit" variant="contrast" disabled={!view().editable || !state().manualId.trim()}>
                {language.t("common.open")}
              </Button>
            </div>
          </form>
        </DialogFooter>
      </Show>
    </Dialog>
  )
}

function updated(value?: string) {
  if (!value) return
  const date = new Date(value)

  if (Number.isNaN(date.getTime())) return

  return date.toDateString() === new Date().toDateString()
    ? date.toLocaleTimeString(undefined, { timeStyle: "short" })
    : date.toLocaleDateString(undefined, { month: "short", day: "numeric" })
}
