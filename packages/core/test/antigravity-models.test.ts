import { describe, expect, test } from "bun:test"
import { Model } from "@opencode/schema/model"
import { Money } from "@opencode/schema/money"
import { Provider } from "@opencode/schema/provider"
import {
  antigravityRoute,
  catalog,
  catalogFromSource,
  officialCatalogCost,
  officialPricingProvider,
  type CatalogSource,
} from "../src/plugin/provider/antigravity/models.js"

const providerID = Provider.ID.antigravity

describe("Antigravity model catalog and effort routing", () => {
  test("prefers modern configOptions and exposes all supported efforts without duplicate model rows", () => {
    const source: CatalogSource = {
      native: {
        currentModelId: "gemini-4-neon",
        models: [
          { id: "gemini-4-neon", name: "Gemini 4 Neon" },
          { id: "new-model", name: "New Model" },
          { id: "orchestrator", name: "Orchestrator" },
        ],
        thoughtLevels: [
          { id: "none", name: "None" },
          { id: "low", name: "Low" },
          { id: "medium", name: "Medium" },
          { id: "high", name: "High" },
          { id: "xhigh", name: "Extra" },
          { id: "max", name: "Max" },
        ],
      },
      legacy: {
        currentModelId: "gemini-4-neon-high",
        models: [
          { id: "gemini-4-neon-none", name: "Gemini 4 Neon (None)" },
          { id: "gemini-4-neon-low", name: "Gemini 4 Neon (Low)" },
          { id: "gemini-4-neon-medium", name: "Gemini 4 Neon (Medium)" },
          { id: "gemini-4-neon-high", name: "Gemini 4 Neon (High)" },
          { id: "gemini-4-neon-xhigh", name: "Gemini 4 Neon (XHigh)" },
          { id: "gemini-4-neon-max", name: "Gemini 4 Neon (Max)" },
          { id: "new-model-low", name: "New Model (Low)" },
          { id: "new-model-high", name: "New Model (High)" },
        ],
      },
    }
    const models = catalogFromSource(source)
    expect(models.map((model) => model.id)).toEqual(["gemini-4-neon", "new-model", "orchestrator"])
    const neon = models.find((model) => model.id === "gemini-4-neon")!
    expect(neon.modelID).toBe("gemini-4-neon")
    expect(neon.variants.map((variant) => String(variant.id))).toEqual(["none", "low", "medium", "high", "xhigh", "max"])
    expect(neon.variants.map((variant) => variant.settings)).toEqual([
      { acpModelID: "gemini-4-neon", acpEffort: "none" },
      { acpModelID: "gemini-4-neon", acpEffort: "low" },
      { acpModelID: "gemini-4-neon", acpEffort: "medium" },
      { acpModelID: "gemini-4-neon", acpEffort: "high" },
      { acpModelID: "gemini-4-neon", acpEffort: "xhigh" },
      { acpModelID: "gemini-4-neon", acpEffort: "max" },
    ])
    expect(models.find((model) => model.id === "new-model")?.variants.map((variant) => String(variant.id))).toEqual([
      "low",
      "high",
    ])
    expect(models.find((model) => model.id === "orchestrator")?.variants).toEqual([])
  })

  test("groups legacy-only choices for all six efforts and keeps base family defaults", () => {
    const models = catalog(
      [
        { id: "legacy-model-none", name: "Legacy Model (None)" },
        { id: "legacy-model-low", name: "Legacy Model (Low)" },
        { id: "legacy-model-medium", name: "Legacy Model (Medium)" },
        { id: "legacy-model-high", name: "Legacy Model (High)" },
        { id: "legacy-model-xhigh", name: "Legacy Model (XHigh)" },
        { id: "legacy-model-max", name: "Legacy Model (Max)" },
        { id: "single", name: "Single" },
      ],
      true,
    )
    expect(models.map((model) => model.id)).toEqual(["single", "legacy-model"])
    const grouped = models.find((model) => model.id === "legacy-model")!
    expect(grouped.modelID).toBe("legacy-model")
    expect(grouped.variants.map((variant) => String(variant.id))).toEqual(["none", "low", "medium", "high", "xhigh", "max"])
    expect(grouped.variants.find((variant) => variant.id === "max")?.settings).toEqual({
      acpModelID: "legacy-model-max",
    })
  })

  test("routes default family selections without an explicit effort and maps variants and old ids", () => {
    const source: CatalogSource = {
      native: {
        currentModelId: "gemini-4-neon",
        models: [{ id: "gemini-4-neon", name: "Gemini 4 Neon" }],
        thoughtLevels: [
          { id: "low", name: "Low" },
          { id: "high", name: "High" },
        ],
      },
    }
    const models = catalogFromSource(source).map((model) => ({
      ...Model.Info.default(providerID, Model.ID.make(model.id)),
      modelID: Model.ID.make(model.modelID),
      name: model.name,
      variants: variantModels(model),
    }))
    expect(antigravityRoute(models, Model.Ref.make({ providerID, id: Model.ID.make("gemini-4-neon") }))).toEqual({
      modelID: "gemini-4-neon",
      catalogModelID: Model.ID.make("gemini-4-neon"),
    })
    expect(
      antigravityRoute(
        models,
        Model.Ref.make({ providerID, id: Model.ID.make("gemini-4-neon"), variant: Model.VariantID.make("default") }),
      ),
    ).toEqual({
      modelID: "gemini-4-neon",
      catalogModelID: Model.ID.make("gemini-4-neon"),
    })
    expect(
      antigravityRoute(
        models,
        Model.Ref.make({ providerID, id: Model.ID.make("gemini-4-neon"), variant: Model.VariantID.make("high") }),
      ),
    ).toEqual({
      modelID: "gemini-4-neon",
      catalogModelID: Model.ID.make("gemini-4-neon"),
      effort: "high",
    })
    // Old clients that stored the exact legacy wire id still resolve to the family and explicit effort.
    expect(
      antigravityRoute(models, Model.Ref.make({ providerID, id: Model.ID.make("gemini-4-neon-low") })),
    ).toEqual({
      modelID: "gemini-4-neon",
      catalogModelID: Model.ID.make("gemini-4-neon"),
      effort: "low",
    })
  })

  test("legacy variants keep exact wire ids while legacy defaults remain base family ids", () => {
    const models = catalog(
      [
        { id: "legacy-model-low", name: "Legacy Model (Low)" },
        { id: "legacy-model-high", name: "Legacy Model (High)" },
      ],
      true,
    ).map((model) => ({
      ...Model.Info.default(providerID, Model.ID.make(model.id)),
      modelID: Model.ID.make(model.modelID),
      name: model.name,
      variants: variantModels(model),
    }))
    expect(antigravityRoute(models, Model.Ref.make({ providerID, id: Model.ID.make("legacy-model") }))).toEqual({
      modelID: "legacy-model",
      catalogModelID: Model.ID.make("legacy-model"),
    })
    expect(
      antigravityRoute(
        models,
        Model.Ref.make({ providerID, id: Model.ID.make("legacy-model"), variant: Model.VariantID.make("high") }),
      ),
    ).toEqual({
      modelID: "legacy-model-high",
      catalogModelID: Model.ID.make("legacy-model"),
    })
  })
})

const price = (value: number) => Money.USDPerMillionTokens.make(value)
const catalogCost = (input: number, output: number, read: number, write: number): Model.Info["cost"] => [
  {
    input: price(input),
    output: price(output),
    cache: { read: price(read), write: price(write) },
  },
]

describe("Antigravity official catalog pricing", () => {
  test("matches only exact Google and Anthropic catalog IDs", () => {
    const google = catalogCost(3, 15, 0.15, 0)
    const anthropic = catalogCost(4, 20, 0.2, 5)
    const calls: Array<[string, string]> = []
    const lookup = (providerID: "google" | "anthropic", id: string) => {
      calls.push([providerID, id])
      if (providerID === "google" && id === "gemini-4-neon") return google
      if (providerID === "anthropic" && id === "claude-opus-5-5") return anthropic
      if (providerID === "google" && id === "gemini-unpriced") return []
      return undefined
    }
    expect(officialPricingProvider("gemini-4-neon")).toBe("google")
    expect(officialPricingProvider("gemma-4-31b-it")).toBe("google")
    expect(officialPricingProvider("claude-sonnet-5-5")).toBe("anthropic")
    expect(officialPricingProvider("custom-model")).toBeUndefined()
    expect(officialCatalogCost("gemini-4-neon", lookup)).toEqual(google)
    expect(officialCatalogCost("claude-opus-5-5", lookup)).toEqual(anthropic)
    expect(officialCatalogCost("gemini-unpriced", lookup)).toEqual([])
    expect(officialCatalogCost("gemini-pro-orchestrator", lookup)).toEqual([])
    expect(officialCatalogCost("gemini-4-neon-high", lookup)).toEqual([])
    expect(officialCatalogCost("custom-model", lookup)).toEqual([])
    expect(officialCatalogCost("claude-opus-5-5", lookup)).not.toBe(anthropic)
    expect(calls).toEqual([
      ["google", "gemini-4-neon"],
      ["anthropic", "claude-opus-5-5"],
      ["google", "gemini-unpriced"],
      ["google", "gemini-pro-orchestrator"],
      ["google", "gemini-4-neon-high"],
      ["anthropic", "claude-opus-5-5"],
    ])
  })
})

function variantModels(model: ReturnType<typeof catalogFromSource>[number]) {
  return model.variants.map((variant) => ({
    id: Model.VariantID.make(variant.id),
    settings: variant.settings,
  }))
}
