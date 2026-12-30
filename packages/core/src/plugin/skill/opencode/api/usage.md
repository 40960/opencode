# usage

## GET /api/experimental/usage/limits (experimental)

Return the OpenCode Go allowance and Console budgets of the OpenCode Console workspace the location is signed in to, or null when it isn't signed in.

Returns: `{ location: Location.PublicRef; data: UsageLimits.Info }`

## GET /api/experimental/usage/antigravity (experimental)

Return each stored Google Antigravity account's remaining quota windows, active flag, cooldown state, and per-account query errors.

Parameters:
- `refresh?: "true" | "false"` Bypass the per-account cache and query every account again.

Returns: `{ location: Location.PublicRef; data: UsageLimits.AntigravityUsage }`

## Types

- `Location.PublicRef`: `{ directory: string }`
- `UsageLimits.AntigravityAccount`: `{ credentialID: string; label?: string; active: boolean; status: "available" | "cooling" | "error"; groups: UsageLimits.AntigravityGroup[]; fetchedAt: number; error?: string; resetAt?: number; cooldown?: UsageLimits.AntigravityCooldown }`
- `UsageLimits.AntigravityBucket`: `{ id?: string; name?: string; window?: string; description?: string; remainingPercent: number; usedPercent?: number; resetAt?: number }`
- `UsageLimits.AntigravityCooldown`: `{ since: number; until: number; reason: string; scope: "account" }`
- `UsageLimits.AntigravityGroup`: `{ name?: string; description?: string; buckets: UsageLimits.AntigravityBucket[] }`
- `UsageLimits.AntigravityUsage`: `{ accounts: UsageLimits.AntigravityAccount[]; fetchedAt: number }`
- `UsageLimits.Budget`: `{ id, limit, spent, scope, per, coverage, models, vendors, inputPriceAtLeast, picked, shared, resetsAt }`
- `UsageLimits.Go`: `{ rolling: UsageLimits.Meter; weekly: UsageLimits.Meter; monthly: UsageLimits.Meter }`
- `UsageLimits.Info`: `{ workspace: { id, name, usageURL }; go?: UsageLimits.Go; budgets: UsageLimits.Budget[] }`
- `UsageLimits.Meter`: `{ percent: number; limited: boolean; resetsAt: number }`
