import { expect, test } from "../../lab/playwright/test"

test("duplicate RTL titles keep their LTR ID tags in separate bidi isolates", async ({ mount }) => {
  const component = await mount("external-session-label--duplicate-rtl")
  const labels = component.locator(".search-list-title")

  await expect(labels).toHaveCount(2)

  for (const index of [0, 1]) {
    const isolates = labels.nth(index).locator("bdi")

    await expect(isolates).toHaveCount(2)
    await expect(isolates.nth(0)).toHaveAttribute("dir", "ltr")
    await expect(isolates.nth(0)).toHaveClass(/shrink-0/)
    await expect(isolates.nth(0)).toContainText(String(index + 1))
    await expect(isolates.nth(1)).toHaveAttribute("dir", "auto")
    await expect(isolates.nth(1)).toHaveClass(/min-w-0/)
    await expect(isolates.nth(1)).toHaveClass(/truncate/)
    await expect(isolates.nth(1)).toHaveText("جلسة")
  }
})
