import { Show } from "solid-js"
import type { visibleRows } from "./external-session-model"

type ExternalSessionRow = ReturnType<typeof visibleRows>[number]

export function ExternalSessionLabel(props: { item: ExternalSessionRow }) {
  return (
    <span class="search-list-title flex min-w-0 items-center gap-1">
      <Show when={props.item.displayIdTag}>
        {(tag) => (
          <bdi dir="ltr" class={props.item.title ? "shrink-0" : "min-w-0 truncate"}>
            {props.item.title ? `[${tag()}]` : tag()}
          </bdi>
        )}
      </Show>
      <Show when={props.item.title}>
        {(title) => (
          <bdi dir="auto" class="min-w-0 truncate">
            {title()}
          </bdi>
        )}
      </Show>
    </span>
  )
}
